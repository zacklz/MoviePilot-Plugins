"""JP catalogue preview and separately authorized, version-pinned submissions."""
from __future__ import annotations

import csv
import hashlib
import io
import json
import re
import sqlite3
import urllib.error
import urllib.parse
import urllib.request
from collections import Counter
from contextlib import closing
from datetime import datetime
from pathlib import Path

from .offline_download import BTIH, ED2K, file_id
from .avdb_client import AVdbClient
from .inode_index import derive_cloud_media_root, parse_cloud_path_from_strm
from .ltx_upgrader import classify_movie_version

SOURCE = "https://raw.githubusercontent.com/liqman/ltx-catalogue/main/data/ltx_catalogue.csv"
LIMIT = 32 * 1024 * 1024


def valid_link(text):
    if ED2K.fullmatch(text):
        return True
    if not text.lower().startswith("magnet:?"):
        return False
    query = urllib.parse.parse_qs(text.split("?", 1)[1])
    return any(BTIH.fullmatch(x) for x in query.get("xt", []))


def parse_snapshot(data, links=None):
    # URLs stay in memory for a single review. Only counts enter the cache.
    reader = csv.DictReader(io.StringIO(data.decode("utf-8-sig"), newline=""), strict=True)
    if not {"code", "links"}.issubset(reader.fieldnames or []):
        raise ValueError("unexpected snapshot header")
    rows = {}
    for row in reader:
        if None in row or None in row.values():
            raise ValueError("incomplete CSV record")
        code = row["code"].strip().upper()
        if not code or len(code) > 100 or code in rows:
            raise ValueError("invalid or duplicate code")
        valid = [v.strip() for v in row["links"].split(" | ") if valid_link(v.strip())]
        rows[code] = len(valid)
        if links is not None:
            links[code] = valid
    return rows


def refresh(db, proxies=None, links=None):
    """Atomic replacement, including changes to previously empty links."""
    db.execute("CREATE TABLE IF NOT EXISTS catalogue(code TEXT PRIMARY KEY, links INTEGER NOT NULL)")
    db.execute("CREATE TABLE IF NOT EXISTS metadata(key TEXT PRIMARY KEY, value TEXT NOT NULL)")
    meta = dict(db.execute("SELECT key,value FROM metadata WHERE key='etag'"))
    old, linked = db.execute("SELECT count(*),count(nullif(links,0)) FROM catalogue").fetchone()
    headers = {}
    if links is None and old and meta.get("etag"):
        headers["If-None-Match"] = meta["etag"]
    mode = "updated"
    try:
        opener = urllib.request.build_opener(urllib.request.ProxyHandler(proxies))
        with opener.open(urllib.request.Request(SOURCE, headers=headers), timeout=35) as resp:
            if resp.status != 200 or resp.geturl() != SOURCE:
                raise ValueError("unexpected response")
            data = resp.read(LIMIT + 1)
            size = resp.headers.get("Content-Length")
            if len(data) > LIMIT or (size and int(size) != len(data)):
                raise ValueError("incomplete or oversized snapshot")
            etag = resp.headers.get("ETag", "")
        rows = parse_snapshot(data, links)
        if len(rows) < max(10000, old * .90) or sum(bool(n) for n in rows.values()) < max(1000, linked * .90):
            raise ValueError("abnormal catalogue size or link coverage")
        with db:
            db.execute("DELETE FROM catalogue")
            db.executemany("INSERT INTO catalogue VALUES (?,?)", rows.items())
            db.executemany("INSERT OR REPLACE INTO metadata VALUES (?,?)", [
                ("etag", etag), ("updated", datetime.now().isoformat(timespec="seconds"))])
    except Exception as exc:
        if not old:
            raise
        mode = "unchanged" if isinstance(exc, urllib.error.HTTPError) and exc.code == 304 and headers else "cached"
    updated = db.execute("SELECT value FROM metadata WHERE key='updated'").fetchone()[0]
    return dict(db.execute("SELECT code,links FROM catalogue")), mode, updated


def key(code):
    # Only broaden AVdb/history exclusions. Never turn a fuzzy hit into a candidate.
    compact = re.sub("[^A-Z0-9]", "", code.upper())
    return re.sub(r"^([A-Z]+)0+([1-9]\d*)$", r"\1\2", compact)


def preview(upgrader, catalogue, articles, downloaded):
    """Read library and queue only. Do not call run(), finalize, rebuild or upsert."""
    if not upgrader.rules or not articles:
        raise ValueError("JP library or AVdb comparison missing")
    blocked = upgrader.store.failed_download_ids()
    avdb = {key(code) for code, group in articles.items()
            if any(file_id(str(article.get("magnet") or "").strip()) not in blocked for article in group)}
    history = {key(c) for c in downloaded}
    groups = {}
    for rule in upgrader.rules:
        if not Path(rule.local_library).is_dir():
            raise ValueError("JP library unavailable")
        for code, paths in upgrader._scan_library_by_code(rule).items():
            groups.setdefault(code, {}).update((p, rule) for p in paths)
    if not groups:
        raise ValueError("empty JP library")
    counts = Counter()
    details = []
    for code, files in sorted(groups.items()):
        versions = {classify_movie_version(p.name, upgrader.already_ltx_kw, upgrader.old_crack_kw)
                    for p in files}
        old = "old_crack" in versions
        status = (upgrader.store.get(code) or {}).get("status")
        links = catalogue.get(code)
        k = key(code)
        if upgrader._is_excluded_prefix(code):
            result = "excluded"
        elif "ltx" in versions:
            result = "already_ltx"
        elif status in ("SUBMITTED", "COMPLETED") or k in history:
            result = "history"
        elif (old and not upgrader.upgrade_old_crack) or (not old and not upgrader.upgrade_censored):
            result = "disabled"
        elif k in avdb:
            result = "avdb"
        elif links is None:
            result = "absent"
        elif not links:
            result = "no_link"
        else:
            result = "old_crack" if old else "censored"
            if old and upgrader.cutoff_epoch is not None:
                dates = [upgrader._resolve_added_date(r, p)[0] for p, r in files.items()]
                if None in dates or min(dates) < upgrader.cutoff_epoch <= max(dates):
                    result = "review"
                elif min(dates) >= upgrader.cutoff_epoch:
                    result = "post_cutoff"
        counts[result] += 1
        details.append({"code": code, "result": result, "links": links, "files": len(files),
                        "version": "ltx" if "ltx" in versions else "old_crack" if old else "censored"})
    return {"time": datetime.now().strftime("%Y-%m-%d %H:%M:%S"), "scanned": len(groups),
            "files": sum(len(g) for g in groups.values()), "catalogue": len(catalogue),
            "linked": sum(bool(n) for n in catalogue.values()), "counts": dict(counts),
            "extra": counts["old_crack"] + counts["censored"], "details": details}


def save_report(db, report):
    with db:
        db.execute("INSERT OR REPLACE INTO metadata VALUES ('report',?)", (json.dumps(report),))


def last_report(path):
    if not path.is_file():
        return {}
    db = sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True, timeout=2)
    try:
        row = db.execute("SELECT value FROM metadata WHERE key='report'").fetchone()
        return json.loads(row[0]) if row else {}
    except (sqlite3.Error, ValueError):
        return {}
    finally:
        db.close()


def submitted_claims(path):
    if not path.is_file():
        return {}
    with closing(sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True, timeout=2)) as db:
        try:
            return dict(db.execute("SELECT code,file_id FROM snapshot_claims WHERE state='SUBMITTED'"))
        except sqlite3.OperationalError as exc:
            if "no such table" in str(exc):
                return {}
            raise


def run_preview(db, upgrader, proxies=None, *, approved=None):
    return run_snapshot(db, upgrader, proxies, approved=approved, submit=False)


def run_snapshot(db, upgrader, proxies=None, *, approved, submit):
    if submit and (upgrader.dry_run or not approved):
        raise ValueError("live run requires an explicit list and non-preview mode")
    links = {} if approved else None
    catalogue, mode, updated = refresh(db, proxies, links) if approved else refresh(db, proxies)
    if submit and mode != "updated":
        raise ValueError("fresh snapshot required")
    client = upgrader.avdb
    if isinstance(client, AVdbClient):
        client.failed_download_ids = upgrader.store.failed_download_ids()
    keywords = upgrader.ltx_search_kw
    articles = client.list_ltx_articles(ltx_keywords=keywords)
    downloaded = client.list_ltx_downloaded_numbers(ltx_keywords=keywords)
    report = preview(upgrader, catalogue, articles, downloaded)
    report.update(source=mode, updated=updated, avdb_codes=len(articles), history_codes=len(downloaded))
    if approved and mode == "updated":
        ready = reviewed_plan(db, report, links, approved, articles, upgrader.store.failed_download_ids())
        report["ready"] = list(ready)
        if submit:
            result = submit_reviewed(db, upgrader, ready)
            report["batch"] = result
            report["ready"] = [c for c in ready if c not in result["submitted"] + result["review"]]
            with db:
                db.execute("INSERT OR REPLACE INTO metadata VALUES ('last_batch',?)",
                           (json.dumps(dict(result, time=report["time"])),))
    if approved:
        previous = db.execute("SELECT value FROM metadata WHERE key='last_batch'").fetchone()
        if previous:
            report["last_batch"] = json.loads(previous[0])
    save_report(db, report)
    return report


def approvals(text):
    """Local per-instance review list. Empty, invalid or ambiguous input grants nothing."""
    approved = {}
    for line in text.splitlines():
        if not line.strip():
            continue
        parts = line.upper().split()
        if (len(parts) != 2 or not re.fullmatch(r"[A-Z0-9]+-[0-9]+", parts[0])
                or not re.fullmatch(r"[A-F0-9]{64}", parts[1]) or parts[0] in approved):
            raise ValueError("invalid review list")
        approved[parts[0]] = parts[1].lower()
    return approved


def digest(link):
    return hashlib.sha256(link.encode("utf-8")).hexdigest()


def reviewed_plan(db, report, links, approved, articles, blocked):
    """A stale preview or a changed URL can never authorize a submission."""
    if report["source"] != "updated":
        raise ValueError("fresh snapshot required")
    db.execute("CREATE TABLE IF NOT EXISTS snapshot_claims("
               "file_id TEXT PRIMARY KEY, code TEXT UNIQUE, state TEXT NOT NULL)")
    busy = dict(db.execute("SELECT file_id,code FROM snapshot_claims"))
    seen = set(busy) | blocked
    claimed = {code for resource, code in busy.items() if resource not in blocked}
    for group in articles.values():
        for art in group:
            identity = file_id(str(art.get("magnet") or "").strip())
            if identity:
                seen.add(identity)
    ready = {}
    for item in report["details"]:
        code = item["code"]
        if item["result"] not in ("old_crack", "censored") or item["files"] != 1:
            continue
        choices = [link for link in links.get(code, []) if file_id(link) not in blocked]
        if len(choices) != 1 or code in claimed:
            continue
        link = choices[0]
        if digest(link) != approved.get(code):
            continue
        identity = file_id(link)
        if not identity or identity in seen:
            continue
        seen.add(identity)
        ready[code] = (identity, link, item["result"])
    return ready


def submit_reviewed(db, upgrader, ready):
    """Reuse the existing lifecycle after acceptance. A lost response is not retried."""
    if upgrader.dry_run or not upgrader.avdb:
        raise ValueError("submission disabled")
    current = {}
    for rule in upgrader.rules:
        for code, files in upgrader._scan_library_by_code(rule).items():
            if code in ready:
                for path in files:
                    current.setdefault(code, {})[path] = rule
    blocked = upgrader.store.failed_download_ids()
    result = {"submitted": [], "review": [], "skipped": []}
    for code, (identity, link, reason) in ready.items():
        if len(result["submitted"]) >= upgrader.batch_limit:
            break
        files = current.get(code, {})
        if identity in blocked or len(files) != 1 or (upgrader.store.get(code) or {}).get("status") in (
                "SUBMITTED", "COMPLETED", "REVIEW"):
            result["skipped"].append(code)
            continue
        path, rule = next(iter(files.items()))
        if (not path.is_file() or not rule.cloud_staging or
                classify_movie_version(path.name, upgrader.already_ltx_kw, upgrader.old_crack_kw) != reason):
            result["skipped"].append(code)
            continue
        old = upgrader.index.lookup_by_library_path(str(path)) or {}
        cloud = old.get("cloud_path") or ""
        if not cloud:
            try:
                cloud = parse_cloud_path_from_strm(
                    path.read_text(encoding="utf-8", errors="ignore"), rule.cloud_inbox,
                    allowed_root=derive_cloud_media_root(rule.cloud_inbox)) or ""
            except OSError:
                result["skipped"].append(code)
                continue
        record = dict(code=code, zone_name=rule.name, reason=reason, old_library_path=str(path),
                      old_inbox_path=old.get("inbox_path") or "", old_cloud_path=cloud,
                      avdb_title=f"{code} Jasna-LTX")
        with db:
            prior = db.execute("SELECT file_id FROM snapshot_claims WHERE code=?", (code,)).fetchone()
            if prior and prior[0] in blocked:
                db.execute("DELETE FROM snapshot_claims WHERE code=? AND file_id=? AND state='SUBMITTED'",
                           (code, prior[0]))
            created = db.execute("INSERT OR IGNORE INTO snapshot_claims VALUES (?,?,'PENDING')",
                                 (identity, code)).rowcount
        if not created:
            result["skipped"].append(code)
            continue
        try:
            upgrader.avdb.submit_snapshot(code, link, upgrader.downloader, rule.cloud_staging)
        except Exception:
            result["review"].append(code)
            upgrader.store.upsert(**record, status="REVIEW", detail="快照提交未获成功回执，请核对 AVdb 和下载器，未重试")
            with db:
                db.execute("UPDATE snapshot_claims SET state='REVIEW' WHERE file_id=?", (identity,))
            break
        upgrader.store.upsert(**record, status="SUBMITTED", resource_id=identity, submitted_at=datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                              detail="Jasna-LTX 已获 AVdb 提交回执，等待入库")
        with db:
            db.execute("UPDATE snapshot_claims SET state='SUBMITTED' WHERE file_id=?", (identity,))
        result["submitted"].append(code)
    return result
