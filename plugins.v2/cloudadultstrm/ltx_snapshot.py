"""Pluggable Jasna-LTX supplementary catalogue fetcher (liqman/ltx-catalogue)."""
from __future__ import annotations

import csv
import io
import json
import sqlite3
import urllib.error
import urllib.parse
import urllib.request
from contextlib import closing
from datetime import datetime
from pathlib import Path
from typing import Dict, List, Optional, Tuple

from .offline_download import BTIH, ED2K, resource_identity

SOURCE = "https://raw.githubusercontent.com/liqman/ltx-catalogue/main/data/ltx_catalogue.csv"
LIMIT = 32 * 1024 * 1024


def valid_link(text: str) -> bool:
    if ED2K.fullmatch(text):
        return True
    if not text.lower().startswith("magnet:?"):
        return False
    query = urllib.parse.parse_qs(text.split("?", 1)[1])
    return len([x for x in query.get("xt", []) if BTIH.fullmatch(x)]) == 1


def parse_snapshot(data: bytes) -> Dict[str, List[str]]:
    """Parse liqman/ltx-catalogue CSV into code -> validated magnet/ed2k links."""
    reader = csv.DictReader(io.StringIO(data.decode("utf-8-sig"), newline=""), strict=True)
    if not {"code", "links"}.issubset(reader.fieldnames or []):
        raise ValueError("unexpected snapshot header")
    rows: Dict[str, List[str]] = {}
    for row in reader:
        if None in row or None in row.values():
            raise ValueError("incomplete CSV record")
        code = row["code"].strip().upper()
        if not code or len(code) > 100 or code in rows:
            raise ValueError("invalid or duplicate code")
        valid: List[str] = []
        seen_ids = set()
        for raw in row["links"].split(" | "):
            link = raw.strip()
            if not link or not valid_link(link):
                continue
            ident = resource_identity(link)
            if not ident or ident in seen_ids:
                continue
            seen_ids.add(ident)
            valid.append(link)
        rows[code] = valid
    return rows


def _read_cached_links(db: sqlite3.Connection) -> Dict[str, List[str]]:
    rows = db.execute("SELECT code, links_json FROM catalogue_links").fetchall()
    out: Dict[str, List[str]] = {}
    for code, raw_json in rows:
        try:
            parsed = json.loads(raw_json)
            if isinstance(parsed, list):
                out[str(code).upper()] = [str(x) for x in parsed if isinstance(x, str)]
        except ValueError:
            continue
    return out


def fetch_extra_links(
    db: sqlite3.Connection,
    proxies: Optional[dict] = None,
) -> Tuple[Dict[str, List[str]], str, str]:
    """Fetch Jasna-LTX CSV with ETag conditional caching and sanity checks.

    Returns (links_by_code, mode, updated_iso) where mode is one of
    'updated', 'unchanged', or 'cached'.
    """
    db.execute("CREATE TABLE IF NOT EXISTS catalogue_links(code TEXT PRIMARY KEY, links_json TEXT NOT NULL)")
    db.execute("CREATE TABLE IF NOT EXISTS metadata(key TEXT PRIMARY KEY, value TEXT NOT NULL)")
    meta = dict(db.execute("SELECT key, value FROM metadata WHERE key IN ('links_etag', 'links_updated')"))
    cached = _read_cached_links(db)
    old_total = len(cached)
    old_linked = sum(1 for v in cached.values() if v)
    headers: Dict[str, str] = {}
    if old_total and meta.get("links_etag"):
        headers["If-None-Match"] = meta["links_etag"]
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
        linked_cnt = sum(1 for v in rows.values() if v)
        if len(rows) < max(10000, old_total * 0.90) or linked_cnt < max(1000, old_linked * 0.90):
            raise ValueError("abnormal catalogue size or link coverage")
        now_iso = datetime.now().isoformat(timespec="seconds")
        with db:
            db.execute("DELETE FROM catalogue_links")
            db.executemany(
                "INSERT INTO catalogue_links VALUES (?, ?)",
                ((code, json.dumps(links, ensure_ascii=False)) for code, links in rows.items()),
            )
            db.executemany(
                "INSERT OR REPLACE INTO metadata VALUES (?, ?)",
                [("links_etag", etag), ("links_updated", now_iso)],
            )
        return rows, mode, now_iso
    except Exception as exc:
        if not old_total:
            raise
        mode = "unchanged" if isinstance(exc, urllib.error.HTTPError) and exc.code == 304 and headers else "cached"
        return cached, mode, meta.get("links_updated", "")


def submitted_claims(path: Path) -> Dict[str, str]:
    """Read legacy v2.3.x snapshot_claims so pre-v2.3.3 SUBMITTED rows keep resource_id fallback."""
    if not path.is_file():
        return {}
    with closing(sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True, timeout=2)) as db:
        try:
            return dict(db.execute("SELECT code, file_id FROM snapshot_claims WHERE state='SUBMITTED'"))
        except sqlite3.OperationalError as exc:
            if "no such table" in str(exc):
                return {}
            raise
