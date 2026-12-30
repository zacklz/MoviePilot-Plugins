"""Read-only JP catalogue comparison. Never add snapshot rows to the AVdb queue."""
from __future__ import annotations

import csv
import io
import json
import re
import sqlite3
import urllib.error
import urllib.parse
import urllib.request
from collections import Counter
from datetime import datetime
from pathlib import Path

from .ltx_upgrader import classify_movie_version

SOURCE = "https://raw.githubusercontent.com/liqman/ltx-catalogue/main/data/ltx_catalogue.csv"
LIMIT = 32 * 1024 * 1024
ED2K = re.compile(r"ed2k://\|file\|[^|]+\|[1-9]\d*\|[a-f0-9]{32}\|(?:[^/]*\|)?/", re.I)
BTIH = re.compile(r"urn:btih:(?:[a-f0-9]{40}|[a-z2-7]{32})", re.I)


def valid_link(text):
    if ED2K.fullmatch(text):
        return True
    if not text.lower().startswith("magnet:?"):
        return False
    query = urllib.parse.parse_qs(text.split("?", 1)[1])
    return any(BTIH.fullmatch(x) for x in query.get("xt", []))


def parse_snapshot(data):
    # Do not retain URLs, titles or third-party filenames, even in the cache.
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
        rows[code] = sum(valid_link(item.strip()) for item in row["links"].split(" | "))
    return rows


def refresh(db, proxies=None):
    """Atomic replacement, including changes to previously empty links."""
    db.execute("CREATE TABLE IF NOT EXISTS catalogue(code TEXT PRIMARY KEY, links INTEGER NOT NULL)")
    db.execute("CREATE TABLE IF NOT EXISTS metadata(key TEXT PRIMARY KEY, value TEXT NOT NULL)")
    meta = dict(db.execute("SELECT key,value FROM metadata WHERE key='etag'"))
    old, linked = db.execute("SELECT count(*),count(nullif(links,0)) FROM catalogue").fetchone()
    headers = {}
    if old and meta.get("etag"):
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
        rows = parse_snapshot(data)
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
    avdb = {key(c) for c in articles}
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


def run_preview(db, upgrader, proxies=None):
    catalogue, mode, updated = refresh(db, proxies)
    client = upgrader.avdb
    keywords = upgrader.ltx_search_kw
    articles = client.list_ltx_articles(ltx_keywords=keywords)
    downloaded = client.list_ltx_downloaded_numbers(ltx_keywords=keywords)
    report = preview(upgrader, catalogue, articles, downloaded)
    report.update(source=mode, updated=updated, avdb_codes=len(articles), history_codes=len(downloaded))
    save_report(db, report)
    return report
