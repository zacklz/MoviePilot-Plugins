"""Module 4 (v2.0): AVdb LTX Crack Upgrade State Machine.

Features:
- Dual recognition of upgradeable JP movies:
  1. Keyword-based: identifies already-LTX vs old-crack (-U/-UC/破解/无码) vs censored (un-cracked).
  2. Date-cutoff-based: upgrades old_crack items added before a configurable cutoff date
     (authoritative Emby DateCreated -> NFO <dateadded> -> .strm mtime), putting missing/mixed
     dates into REVIEW instead of blindly acting.
- AVdb-only integration: checks AVdb LTX articles + AVdb LTX download history (zero duplicate pushes)
  and submits downloads straight into rule.cloud_staging (never drifts to stale paths!).
- Safe replacement (verify new before deleting old / 新版入库验收后再删旧版): ONLY cleans the old censored/old-crack
  library STRM + inbox STRM + 115 source file AFTER verifying the new LTX version has landed in
  the library with a valid NFO!
"""
from __future__ import annotations

import os
import re
import sqlite3
import threading
import time
import xml.etree.ElementTree as ET
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import Callable, Dict, Iterable, List, Optional, Set, Tuple

from .avdb_client import AVdbClient
from .inode_index import InodeIndex, derive_cloud_media_root, parse_cloud_path_from_strm
from .models import ZoneRule
from .offline_download import resource_identity
from .sanitizer import parse_code
from .webdav import WebDAVClient


DEFAULT_LTX_SEARCH_KEYWORDS = "LTX"
DEFAULT_LTX_ALREADY_KEYWORDS = "LTX,LTX破解"
DEFAULT_OLD_CRACK_KEYWORDS = "-U,-UC,-URC,-UCR,破解,无码,无码破解,UNCENSORED,LEAK"
DEFAULT_LTX_EXCLUDE_PREFIXES = "REBD,OAE,OFJE,IDBD"

NFO_DATEADDED_RE = re.compile(r"<dateadded>\s*([^<]+?)\s*</dateadded>", re.I)
YMD_RE = re.compile(r"(\d{4})[-/](\d{1,2})[-/](\d{1,2})")
YEAR_4_RE = re.compile(r"\b((?:19|20)\d{2})\b")
XML_ACTOR_RE = re.compile(r"<actor\b[^>]*>.*?<name>\s*(?:<!\[CDATA\[)?(.*?)(?:\]\]>)?\s*</name>", re.I | re.S)


def _format_actor_summary(actors: List[str]) -> str:
    deduped: List[str] = []
    seen: Set[str] = set()
    for a in actors:
        name = re.sub(r"\s+", " ", str(a or "").strip())
        if name and name not in seen:
            seen.add(name)
            deduped.append(name)
    if not deduped:
        return "未知"
    if len(deduped) <= 2:
        return "、".join(deduped)
    return f"{'、'.join(deduped[:2])} 等{len(deduped)}人"


def _extract_ymd_or_year(raw: str) -> str:
    txt = (raw or "").strip()
    if not txt:
        return ""
    m = YMD_RE.search(txt)
    if m:
        return f"{int(m.group(1)):04d}-{int(m.group(2)):02d}-{int(m.group(3)):02d}"
    m_yr = YEAR_4_RE.search(txt)
    return m_yr.group(1) if m_yr else ""


def read_movie_nfo_meta(strm_path: Path, code: str = "") -> Dict[str, str]:
    """Read actors and release date from sidecar .nfo, falling back to '{CODE} {ACTORS} {YEAR}' folder name."""
    actors: List[str] = []
    release_date = ""

    nfo: Optional[Path] = None
    cand = strm_path.with_suffix(".nfo")
    if cand.is_file():
        nfo = cand
    elif strm_path.parent.is_dir():
        for p in sorted(strm_path.parent.glob("*.nfo")):
            if p.is_file():
                nfo = p
                break

    if nfo is not None:
        try:
            root = ET.parse(nfo).getroot()
            for node in root.findall("./actor/name"):
                if node.text and node.text.strip():
                    actors.append(node.text.strip())
            for tag in ("premiered", "releasedate", "release"):
                val = _extract_ymd_or_year(root.findtext(tag) or "")
                if val:
                    release_date = val
                    break
            if not release_date:
                tagline = root.findtext("tagline") or ""
                m_tag = YMD_RE.search(tagline)
                if m_tag:
                    release_date = f"{int(m_tag.group(1)):04d}-{int(m_tag.group(2)):02d}-{int(m_tag.group(3)):02d}"
            if not release_date:
                release_date = _extract_ymd_or_year(root.findtext("year") or "")
        except Exception:
            try:
                raw_txt = nfo.read_text(encoding="utf-8", errors="ignore")
            except OSError:
                raw_txt = ""
            if raw_txt:
                for m_act in XML_ACTOR_RE.finditer(raw_txt):
                    val = m_act.group(1).strip()
                    if val:
                        actors.append(val)
                for tag in ("premiered", "releasedate", "release", "tagline", "year"):
                    m_dt = re.search(rf"<{tag}\b[^>]*>\s*(?:<!\[CDATA\[)?(.*?)(?:\]\]>)?\s*</{tag}>", raw_txt, re.I | re.S)
                    if m_dt:
                        val = _extract_ymd_or_year(m_dt.group(1))
                        if val:
                            release_date = val
                            break

    # Folder name fallback: '{CODE} {ACTORS} {YEAR}'
    eff_code = (code or parse_code(strm_path.name, "JP") or parse_code(strm_path.parent.name, "JP") or "").strip()
    if (not actors or not release_date) and eff_code and strm_path.parent.name:
        folder_name = strm_path.parent.name.strip()
        m_prefix = re.match(rf"^{re.escape(eff_code)}(?:[\s._-]+(.*))?$", folder_name, re.I)
        if m_prefix:
            rest = (m_prefix.group(1) or "").strip()
            m_yr = re.search(r"(?:^|\s)((?:19|20)\d{2})$", rest)
            if m_yr:
                if not release_date:
                    release_date = m_yr.group(1)
                rest = rest[:m_yr.start()].strip()
            if not actors and rest:
                for part in re.split(r"[,，/、]+", rest):
                    tok = part.strip()
                    if tok:
                        actors.append(tok)

    return {
        "actors": _format_actor_summary(actors),
        "release_date": release_date or "未知",
    }


def parse_csv_tokens(raw: str) -> List[str]:
    return [t.strip() for t in (raw or "").replace("，", ",").split(",") if t.strip()]


def parse_cutoff_epoch(cutoff_date: str) -> Optional[int]:
    val = (cutoff_date or "").strip()
    if not val:
        return None
    for fmt in ("%Y-%m-%d", "%Y/%m/%d", "%Y-%m-%d %H:%M:%S"):
        try:
            return int(datetime.strptime(val, fmt).timestamp())
        except ValueError:
            continue
    return None


def _matches_any_keyword(filename: str, keywords: Iterable[str]) -> bool:
    stem = Path(filename).stem
    upper_stem = stem.upper()
    for kw in keywords:
        k = kw.strip()
        if not k:
            continue
        ku = k.upper()
        if ku.startswith("-"):
            # Suffix/token match like -U or -UC: must appear as delimited token, not inside a word
            bare = re.escape(ku.lstrip("-"))
            if re.search(rf"(?:^|[-_.\s]){bare}(?:$|[-_.\s])", upper_stem):
                return True
        else:
            if ku in upper_stem or k in stem:
                return True
    return False


def classify_movie_version(
    filename: str,
    already_ltx_keywords: Iterable[str],
    old_crack_keywords: Iterable[str],
) -> str:
    """Classify a movie filename into 'ltx' | 'old_crack' | 'censored'."""
    if _matches_any_keyword(filename, already_ltx_keywords):
        return "ltx"
    if _matches_any_keyword(filename, old_crack_keywords):
        return "old_crack"
    return "censored"


def read_nfo_dateadded_epoch(strm_path: Path) -> Optional[int]:
    nfo = strm_path.with_suffix(".nfo")
    if not nfo.is_file():
        return None
    try:
        txt = nfo.read_text(encoding="utf-8", errors="ignore")
    except OSError:
        return None
    m = NFO_DATEADDED_RE.search(txt)
    if not m:
        return None
    raw = m.group(1).strip()
    for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%d", "%Y/%m/%d %H:%M:%S", "%Y/%m/%d"):
        try:
            return int(datetime.strptime(raw, fmt).timestamp())
        except ValueError:
            continue
    return None


def is_valid_nfo(strm_path: Path) -> bool:
    nfo = strm_path.with_suffix(".nfo")
    if not nfo.is_file():
        return False
    try:
        ET.parse(nfo)
        return True
    except Exception:
        return False


class LtxUpgradeStore:
    """SQLite state machine tracking LTX upgrade lifecycle per movie code."""

    def __init__(self, db_path: Path) -> None:
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.Lock()
        self._init_db()

    def _connect(self) -> sqlite3.Connection:
        con = sqlite3.connect(str(self.db_path), timeout=30)
        con.row_factory = sqlite3.Row
        return con

    def _init_db(self) -> None:
        with self._lock, self._connect() as con:
            con.execute(
                """
                CREATE TABLE IF NOT EXISTS ltx_upgrades (
                    code TEXT PRIMARY KEY,
                    zone_name TEXT NOT NULL,
                    reason TEXT NOT NULL,
                    status TEXT NOT NULL,
                    old_library_path TEXT NOT NULL,
                    old_inbox_path TEXT,
                    old_cloud_path TEXT,
                    avdb_tid INTEGER,
                    avdb_title TEXT,
                    submitted_at TEXT,
                    completed_at TEXT,
                    detail TEXT,
                    updated_at REAL NOT NULL
                )
                """
            )
            con.execute(
                "CREATE INDEX IF NOT EXISTS idx_ltx_status ON ltx_upgrades(status)"
            )

            columns = {row["name"] for row in con.execute("PRAGMA table_info(ltx_upgrades)")}
            if "resource_id" not in columns:
                con.execute("ALTER TABLE ltx_upgrades ADD COLUMN resource_id TEXT NOT NULL DEFAULT ''")
            con.execute(
                "CREATE TABLE IF NOT EXISTS failed_ltx_downloads ("
                "resource_id TEXT PRIMARY KEY, code TEXT NOT NULL)"
            )

    def failed_download_ids(self) -> Set[str]:
        with self._lock, self._connect() as con:
            return {row["resource_id"] for row in con.execute("SELECT resource_id FROM failed_ltx_downloads")}

    def failed_download_codes(self) -> Set[str]:
        with self._lock, self._connect() as con:
            return {row["code"] for row in con.execute("SELECT DISTINCT code FROM failed_ltx_downloads")}

    def mark_download_failed(self, code: str, identity: str, submitted_at: str) -> bool:
        if not identity or not submitted_at:
            return False
        with self._lock, self._connect() as con:
            changed = con.execute(
                "UPDATE ltx_upgrades SET status='DOWNLOAD_FAILED', detail=?, updated_at=? "
                "WHERE code=? AND status='SUBMITTED' AND submitted_at=? AND resource_id IN ('',?)",
                ("115 离线下载失败，已排除此资源，等待其他版本", time.time(), code, submitted_at, identity),
            ).rowcount
            if changed:
                con.execute("INSERT OR IGNORE INTO failed_ltx_downloads VALUES (?,?)", (identity, code))
            return bool(changed)

    def clear_failed_download(self, code: str, identity: str = "") -> int:
        """Remove a recovered resource from the failed download blacklist."""
        norm_code = (code or "").strip().upper()
        norm_id = (identity or "").strip().lower()
        if not norm_code:
            return 0
        with self._lock, self._connect() as con:
            if norm_id:
                cur = con.execute(
                    "DELETE FROM failed_ltx_downloads WHERE code = ? AND resource_id = ?",
                    (norm_code, norm_id),
                )
            else:
                cur = con.execute(
                    "DELETE FROM failed_ltx_downloads WHERE code = ?",
                    (norm_code,),
                )
            return int(cur.rowcount or 0)

    def get(self, code: str) -> Optional[dict]:
        with self._lock, self._connect() as con:
            row = con.execute(
                "SELECT * FROM ltx_upgrades WHERE code = ?", (code.upper(),)
            ).fetchone()
            return dict(row) if row else None

    def upsert(
        self,
        *,
        code: str,
        zone_name: str,
        reason: str,
        status: str,
        old_library_path: str,
        old_inbox_path: str = "",
        old_cloud_path: str = "",
        avdb_tid: Optional[int] = None,
        avdb_title: str = "",
        submitted_at: str = "",
        completed_at: str = "",
        detail: str = "",
        resource_id: str = "",
    ) -> None:
        now = time.time()
        with self._lock, self._connect() as con:
            con.execute(
                """
                INSERT INTO ltx_upgrades
                    (code, zone_name, reason, status, old_library_path, old_inbox_path,
                     old_cloud_path, avdb_tid, avdb_title, submitted_at, completed_at, detail, updated_at, resource_id)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(code) DO UPDATE SET
                    zone_name=excluded.zone_name,
                    reason=excluded.reason,
                    status=excluded.status,
                    old_library_path=excluded.old_library_path,
                    old_inbox_path=COALESCE(NULLIF(excluded.old_inbox_path, ''), ltx_upgrades.old_inbox_path),
                    old_cloud_path=COALESCE(NULLIF(excluded.old_cloud_path, ''), ltx_upgrades.old_cloud_path),
                    avdb_tid=COALESCE(excluded.avdb_tid, ltx_upgrades.avdb_tid),
                    avdb_title=COALESCE(NULLIF(excluded.avdb_title, ''), ltx_upgrades.avdb_title),
                    submitted_at=COALESCE(NULLIF(excluded.submitted_at, ''), ltx_upgrades.submitted_at),
                    completed_at=COALESCE(NULLIF(excluded.completed_at, ''), ltx_upgrades.completed_at),
                    detail=excluded.detail,
                    updated_at=excluded.updated_at,
                    resource_id=CASE WHEN excluded.status='SUBMITTED' THEN excluded.resource_id ELSE ltx_upgrades.resource_id END
                """,
                (
                    code.upper(),
                    zone_name,
                    reason,
                    status,
                    old_library_path,
                    old_inbox_path,
                    old_cloud_path,
                    avdb_tid,
                    avdb_title,
                    submitted_at,
                    completed_at,
                    detail,
                    now,
                    resource_id,
                ),
            )

    def list_by_status(self, status: str) -> List[dict]:
        with self._lock, self._connect() as con:
            rows = con.execute(
                "SELECT * FROM ltx_upgrades WHERE status = ? ORDER BY updated_at DESC",
                (status,),
            ).fetchall()
            return [dict(r) for r in rows]

    def list_non_candidate(self, limit: int = 2000) -> List[dict]:
        with self._lock, self._connect() as con:
            rows = con.execute(
                "SELECT * FROM ltx_upgrades WHERE status != 'CANDIDATE' ORDER BY updated_at DESC LIMIT ?",
                (int(limit),),
            ).fetchall()
            return [dict(r) for r in rows]

    def recent(self, limit: int = 30) -> List[dict]:
        with self._lock, self._connect() as con:
            rows = con.execute(
                "SELECT * FROM ltx_upgrades ORDER BY updated_at DESC LIMIT ?",
                (int(limit),),
            ).fetchall()
            return [dict(r) for r in rows]

    def summary_counts(self) -> Dict[str, int]:
        with self._lock, self._connect() as con:
            rows = con.execute(
                "SELECT status, COUNT(*) AS cnt FROM ltx_upgrades GROUP BY status"
            ).fetchall()
            return {r["status"]: int(r["cnt"]) for r in rows}


@dataclass
class LtxRunReport:
    scanned_movies: int = 0
    candidates_found: int = 0
    review_items: int = 0
    submitted: int = 0
    dry_would_submit: int = 0
    completed_replacements: int = 0
    dry_would_cleanup_old: int = 0
    skipped_history: int = 0
    skipped_already_ltx: int = 0
    skipped_post_cutoff: int = 0
    errors: int = 0
    events: List[dict] = field(default_factory=list)

    def to_dict(self) -> dict:
        return {
            "scanned_movies": self.scanned_movies,
            "candidates_found": self.candidates_found,
            "review_items": self.review_items,
            "submitted": self.submitted,
            "dry_would_submit": self.dry_would_submit,
            "completed_replacements": self.completed_replacements,
            "dry_would_cleanup_old": self.dry_would_cleanup_old,
            "skipped_history": self.skipped_history,
            "skipped_already_ltx": self.skipped_already_ltx,
            "skipped_post_cutoff": self.skipped_post_cutoff,
            "errors": self.errors,
        }


class LtxUpgrader:
    """Coordinates JP old-movie scanning, AVdb LTX download submission, and safe old-version cleanup."""

    def __init__(
        self,
        *,
        rules: List[ZoneRule],
        store: LtxUpgradeStore,
        index: InodeIndex,
        avdb: Optional[AVdbClient],
        dav: Optional[WebDAVClient] = None,
        dry_run: bool = True,
        upgrade_censored: bool = True,
        upgrade_old_crack: bool = True,
        cleanup_old_after_upgrade: bool = True,
        cutoff_date: str = "",
        ltx_search_keywords: str = DEFAULT_LTX_SEARCH_KEYWORDS,
        already_ltx_keywords: str = DEFAULT_LTX_ALREADY_KEYWORDS,
        old_crack_keywords: str = DEFAULT_OLD_CRACK_KEYWORDS,
        exclude_prefixes: str = DEFAULT_LTX_EXCLUDE_PREFIXES,
        downloader: str = "clouddrive",
        batch_limit: int = 5,
        emby_dates: Optional[Dict[str, int]] = None,
        extra_sources: Optional[Dict[str, Dict[str, List[str]]]] = None,
        offline_client: Any = None,
        direct_submit_delay: float = 2.0,
        logger_fn: Optional[Callable[[str], None]] = None,
    ) -> None:
        self.rules = [r for r in rules if r.region == "JP"]
        self.store = store
        self.index = index
        self.avdb = avdb
        self.dav = dav
        self.dry_run = dry_run
        self.upgrade_censored = upgrade_censored
        self.upgrade_old_crack = upgrade_old_crack
        self.cleanup_old_after_upgrade = cleanup_old_after_upgrade
        self.cutoff_date = (cutoff_date or "").strip()
        self.cutoff_epoch = parse_cutoff_epoch(self.cutoff_date)
        self.ltx_search_kw = parse_csv_tokens(ltx_search_keywords or DEFAULT_LTX_SEARCH_KEYWORDS) or ["LTX"]
        self.already_ltx_kw = parse_csv_tokens(already_ltx_keywords or DEFAULT_LTX_ALREADY_KEYWORDS)
        self.old_crack_kw = parse_csv_tokens(old_crack_keywords or DEFAULT_OLD_CRACK_KEYWORDS)
        self.exclude_prefixes = {p.upper() for p in parse_csv_tokens(exclude_prefixes)}
        self.downloader = (downloader or "clouddrive").strip()
        self.batch_limit = max(1, int(batch_limit or 5))
        self.emby_dates = emby_dates or {}
        self.extra_sources = extra_sources or {}
        self.offline_client = offline_client
        self.direct_submit_delay = max(0.0, float(direct_submit_delay))
        self._log = logger_fn or (lambda msg: None)

    def _pick_extra_source_article(self, code: str, blocked: Set[str]) -> Optional[dict]:
        """Fallback to supplementary sources (e.g. Jasna-LTX) only when AVdb has no match
        and exactly one unambiguous non-blocked resource link exists."""
        for src_name, src_map in self.extra_sources.items():
            raw_links = src_map.get(code) or []
            if not raw_links:
                continue
            unique: Dict[str, str] = {}
            for link in raw_links:
                clean = str(link or "").strip()
                ident = resource_identity(clean)
                if not ident or ident in blocked:
                    continue
                unique.setdefault(ident, clean)
            if len(unique) != 1:
                continue
            ident, chosen = next(iter(unique.items()))
            return {
                "tid": 0,
                "title": f"{code} {src_name}",
                "magnet": chosen,
                "source": src_name,
                "raw_link": chosen,
                "resource_id": ident,
            }
        return None

    def _resolve_added_date(self, rule: ZoneRule, strm_path: Path) -> Tuple[Optional[int], str]:
        """Resolve library entry timestamp: Emby DateCreated -> NFO <dateadded> -> file mtime."""
        if self.emby_dates:
            norm_lib = str(strm_path).replace("\\", "/")
            lib_root = rule.local_library.rstrip("/")
            ms_root = rule.media_server_prefix.rstrip("/")
            candidates = [norm_lib]
            if ms_root and norm_lib.startswith(lib_root + "/"):
                candidates.insert(0, ms_root + norm_lib[len(lib_root):])
            for c in candidates:
                if c in self.emby_dates:
                    return self.emby_dates[c], "emby"
        nfo_ts = read_nfo_dateadded_epoch(strm_path)
        if nfo_ts is not None:
            return nfo_ts, "nfo"
        try:
            return int(strm_path.stat().st_mtime), "mtime"
        except OSError:
            return None, "missing"

    def _scan_library_by_code(self, rule: ZoneRule) -> Dict[str, List[Path]]:
        grouped: Dict[str, List[Path]] = {}
        lib_root = Path(rule.local_library)
        if not lib_root.is_dir():
            return grouped
        for strm in sorted(lib_root.rglob("*.strm")):
            if ".ngi-wash-recycle" in strm.parts:
                continue
            code = parse_code(strm.name, "JP") or parse_code(strm.parent.name, "JP")
            if not code:
                continue
            grouped.setdefault(code.upper(), []).append(strm)
        return grouped

    def _is_excluded_prefix(self, code: str) -> bool:
        prefix = code.split("-", 1)[0].upper()
        return prefix in self.exclude_prefixes

    @staticmethod
    def _code_lookup_keys(code: str) -> List[str]:
        """Return exact uppercase code plus digit-prefix-stripped alias (e.g. 259LUXU-1006 -> LUXU-1006)."""
        norm = (code or "").strip().upper()
        if not norm:
            return []
        keys = [norm]
        m = re.fullmatch(r"\d+([A-Z]{2,}-\d+)", norm)
        if m and m.group(1) not in keys:
            keys.append(m.group(1))
        return keys

    def _collect_strms_for_code(self, by_code: Dict[str, List[Path]], code: str) -> List[Path]:
        """Look up library STRMs for a code, tolerating scraper stripping/adding leading digits (e.g. 259LUXU -> LUXU)."""
        keys = self._code_lookup_keys(code)
        found: List[Path] = []
        seen: Set[str] = set()
        for k in keys:
            for p in by_code.get(k) or []:
                sp = str(p)
                if sp not in seen:
                    seen.add(sp)
                    found.append(p)
        if not found and keys:
            target_base = keys[-1]
            for k, paths in by_code.items():
                k_keys = self._code_lookup_keys(k)
                if k_keys and k_keys[-1] == target_base:
                    for p in paths:
                        sp = str(p)
                        if sp not in seen:
                            seen.add(sp)
                            found.append(p)
        return found

    def _phase_a_complete_landed_upgrades(
        self,
        rule: ZoneRule,
        by_code: Dict[str, List[Path]],
        report: LtxRunReport,
        target_codes: Optional[Set[str]] = None,
    ) -> None:
        """Verify new LTX version with valid NFO BEFORE deleting old version.

        Checks both SUBMITTED items and DOWNLOAD_FAILED items (in case an initially failed 115 offline
        task later succeeded via retry or delay). For DOWNLOAD_FAILED recovery, requires an explicit
        LTX-tagged .strm + valid NFO (never uses loose mtime fallback).
        """
        pending_rows = (
            self.store.list_by_status("SUBMITTED")
            + self.store.list_by_status("DOWNLOAD_FAILED")
        )
        submitted_rows = [
            r for r in pending_rows
            if r["zone_name"] == rule.name
            and (target_codes is None or str(r["code"]).upper() in target_codes)
        ]
        now_str = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        allowed_media_root = derive_cloud_media_root(rule.cloud_inbox)
        allowed_prefix = "/" + allowed_media_root.strip("/") + "/"
        for row in submitted_rows:
            code = row["code"]
            was_download_failed = row.get("status") == "DOWNLOAD_FAILED"
            strms = self._collect_strms_for_code(by_code, code)
            old_lib = Path(row["old_library_path"])
            try:
                old_ino = old_lib.stat().st_ino if old_lib.is_file() else None
            except OSError:
                old_ino = None
            sub_epoch = parse_cutoff_epoch(row.get("submitted_at") or "") or 0
            # Primary: newly landed LTX-tagged .strm with valid NFO
            new_ltx_strms = [
                p for p in strms
                if str(p) != str(old_lib)
                and classify_movie_version(p.name, self.already_ltx_kw, self.old_crack_kw) == "ltx"
                and is_valid_nfo(p)
            ]
            # Fallback (SUBMITTED only): if scraper didn't keep -LTX in filename, accept distinct path+inode landed after submit_at
            if not new_ltx_strms and not was_download_failed and sub_epoch > 0:
                for p in strms:
                    if str(p) == str(old_lib) or not is_valid_nfo(p):
                        continue
                    try:
                        st = p.stat()
                    except OSError:
                        continue
                    if old_ino is not None and st.st_ino == old_ino:
                        continue
                    if st.st_mtime >= sub_epoch:
                        new_ltx_strms.append(p)
            if not new_ltx_strms:
                continue

            new_strm = new_ltx_strms[0]
            try:
                new_strm_text = new_strm.read_text(encoding="utf-8", errors="ignore")
            except OSError:
                new_strm_text = ""
            if not new_strm_text.strip():
                continue
            new_cloud_path = parse_cloud_path_from_strm(
                new_strm_text, rule.cloud_inbox, allowed_root=allowed_media_root
            )
            meta = read_movie_nfo_meta(new_strm, code=code)
            if meta["actors"] == "未知" or meta["release_date"] == "未知":
                old_meta = read_movie_nfo_meta(old_lib, code=code)
                if meta["actors"] == "未知":
                    meta["actors"] = old_meta["actors"]
                if meta["release_date"] == "未知":
                    meta["release_date"] = old_meta["release_date"]

            if not self.cleanup_old_after_upgrade:
                cleaned_msg = "按配置保留老版不自动删除"
                detail = f"新版 LTX 已入库（{new_strm.name}），{cleaned_msg}"
                self.store.upsert(
                    code=code,
                    zone_name=rule.name,
                    reason=row["reason"],
                    status="COMPLETED",
                    old_library_path=row["old_library_path"],
                    completed_at=now_str,
                    detail=detail,
                )
                if was_download_failed:
                    self.store.clear_failed_download(code, row.get("resource_id") or "")
                report.completed_replacements += 1
                report.events.append(
                    {
                        "time": now_str,
                        "code": code,
                        "status": "COMPLETED",
                        "detail": detail,
                        "actors": meta["actors"],
                        "release_date": meta["release_date"],
                        "new_name": new_strm.name,
                        "cleaned": cleaned_msg,
                        "submitted_at": row.get("submitted_at") or "",
                    }
                )
                continue

            if self.dry_run:
                report.dry_would_cleanup_old += 1
                report.events.append(
                    {
                        "time": now_str,
                        "code": code,
                        "status": "DRY_CLEANUP_OLD",
                        "detail": f"演练：检测到新版 {new_strm.name} 已入库，将安全清理老版 {old_lib.name}",
                        "actors": meta["actors"],
                        "release_date": meta["release_date"],
                        "new_name": new_strm.name,
                        "cleaned": f"演练：拟清理 {old_lib.name}",
                        "submitted_at": row.get("submitted_at") or "",
                    }
                )
                continue

            # Execute safe old-version cleanup (only old files, never touches new LTX!)
            cleaned_parts = []
            old_lib_cloud: Optional[str] = None
            if old_lib.is_file():
                try:
                    old_lib_text = old_lib.read_text(encoding="utf-8", errors="ignore")
                    old_lib_cloud = parse_cloud_path_from_strm(
                        old_lib_text, rule.cloud_inbox, allowed_root=allowed_media_root
                    )
                except OSError:
                    old_lib_cloud = None
                try:
                    os.unlink(old_lib)
                    cleaned_parts.append("老成品STRM")
                except OSError as exc:
                    report.errors += 1
                    self._log(f"[LTX] 删除老成品失败 {old_lib}: {exc}")
                    continue
                old_nfo = old_lib.with_suffix(".nfo")
                if old_nfo.is_file() and old_nfo != new_strm.with_suffix(".nfo"):
                    try:
                        os.unlink(old_nfo)
                    except OSError:
                        pass

            # Clean stale media-info sidecar of old STRM if present
            old_mi = Path(str(old_lib) + ".media-info.json")
            if old_mi.is_file() and str(old_mi) != str(new_strm) + ".media-info.json":
                try:
                    os.unlink(old_mi)
                except OSError:
                    pass

            # Lookup old inbox & 115 cloud file (supports both new inbox hardlinks AND legacy direct library files)
            entry = self.index.lookup_by_library_path(str(old_lib))
            inbox_path_str = (entry or {}).get("inbox_path") or row.get("old_inbox_path") or ""
            cloud_path: Optional[str] = None

            if inbox_path_str:
                inbox_p = Path(inbox_path_str)
                if inbox_p.is_file() and inbox_p.stat().st_nlink == 1:
                    try:
                        live_strm = inbox_p.read_text(encoding="utf-8", errors="ignore")
                    except OSError:
                        live_strm = ""
                    cloud_path = (
                        parse_cloud_path_from_strm(live_strm, rule.cloud_inbox, allowed_root=allowed_media_root)
                        or (entry or {}).get("cloud_path")
                        or row.get("old_cloud_path")
                        or old_lib_cloud
                        or ""
                    )
                    if (
                        self.dav
                        and cloud_path
                        and cloud_path.startswith(allowed_prefix)
                        and cloud_path != new_cloud_path
                    ):
                        if self.dav.delete_file(cloud_path, dry_run=False):
                            cleaned_parts.append("老115源文件")
                    try:
                        os.unlink(inbox_p)
                        cleaned_parts.append("老硬链STRM")
                    except OSError:
                        pass
                self.index.remove_by_library_path(str(old_lib))
            else:
                # Legacy library movie (no inbox hardlink): delete exact old 115 single file recorded before wash
                cloud_path = old_lib_cloud or row.get("old_cloud_path") or (entry or {}).get("cloud_path") or ""
                if (
                    self.dav
                    and cloud_path
                    and cloud_path.startswith(allowed_prefix)
                    and cloud_path != new_cloud_path
                ):
                    if self.dav.delete_file(cloud_path, dry_run=False):
                        cleaned_parts.append("老库115源文件")

            cleaned_desc = " + ".join(cleaned_parts) or "老成品已由刮削器替换"
            detail = f"新版 {new_strm.name} 已入库，已安全清理：{cleaned_desc}"
            self.store.upsert(
                code=code,
                zone_name=rule.name,
                reason=row["reason"],
                status="COMPLETED",
                old_library_path=row["old_library_path"],
                old_inbox_path=inbox_path_str,
                old_cloud_path=cloud_path or "",
                completed_at=now_str,
                detail=detail,
            )
            if was_download_failed:
                self.store.clear_failed_download(code, row.get("resource_id") or "")
            report.completed_replacements += 1
            report.events.append(
                {
                    "time": now_str,
                    "code": code,
                    "status": "COMPLETED",
                    "detail": detail,
                    "actors": meta["actors"],
                    "release_date": meta["release_date"],
                    "new_name": new_strm.name,
                    "cleaned": cleaned_desc,
                    "submitted_at": row.get("submitted_at") or "",
                }
            )
            self._log(f"[LTX] COMPLETED {code}: {detail}")

    def complete_single_code(self, rule: ZoneRule, code: str, candidate_dir: Optional[Path] = None) -> LtxRunReport:
        """Lightweight event-driven handoff: finalize a single SUBMITTED or recovered DOWNLOAD_FAILED code."""
        report = LtxRunReport()
        norm_code = (code or "").strip().upper()
        if not norm_code:
            return report
        existing = self.store.get(norm_code)
        if not existing or existing.get("status") not in ("SUBMITTED", "DOWNLOAD_FAILED") or existing.get("zone_name") != rule.name:
            return report
        strms: List[Path] = []
        search_dirs: List[Path] = []
        if candidate_dir and candidate_dir.is_dir():
            search_dirs.append(candidate_dir)
        old_parent = Path(existing.get("old_library_path") or "").parent
        if old_parent.is_dir() and old_parent not in search_dirs:
            search_dirs.append(old_parent)
        brand_dir = old_parent.parent
        try:
            lib_root = Path(rule.local_library).resolve()
            brand_resolved = brand_dir.resolve()
            inside_lib = brand_dir.is_dir() and (
                brand_resolved == lib_root or lib_root in brand_resolved.parents
            )
        except OSError:
            inside_lib = False
        if inside_lib:
            lookup_lowers = [k.lower() for k in self._code_lookup_keys(norm_code)]
            for d in sorted(brand_dir.iterdir()):
                if (
                    d.is_dir()
                    and d.name != ".ngi-wash-recycle"
                    and any(kl in d.name.lower() for kl in lookup_lowers)
                    and d not in search_dirs
                ):
                    search_dirs.append(d)
        seen: Set[str] = set()
        for d in search_dirs:
            for p in d.glob("*.strm"):
                if p.is_file() and str(p) not in seen:
                    seen.add(str(p))
                    strms.append(p)
        old_lib_str = str(existing.get("old_library_path") or "")
        has_local_ltx = any(
            str(p) != old_lib_str
            and classify_movie_version(p.name, self.already_ltx_kw, self.old_crack_kw) == "ltx"
            and is_valid_nfo(p)
            for p in strms
        )
        by_code: Dict[str, List[Path]] = (
            {norm_code: strms} if (strms and has_local_ltx) else self._scan_library_by_code(rule)
        )
        self._phase_a_complete_landed_upgrades(rule, by_code, report, target_codes={norm_code})
        return report

    def run(self) -> LtxRunReport:
        report = LtxRunReport()
        if not self.rules:
            self._log("[LTX] 未配置 JP 分区，跳过 LTX 洗版扫描")
            return report
        if not self.avdb and not self.extra_sources:
            self._log("[LTX] 未配置 AVdb 且未启用补充数据源，跳过 LTX 洗版扫描")
            return report

        blocked = self.store.failed_download_ids()
        failed_codes = self.store.failed_download_codes() if blocked else set()
        if self.avdb:
            if isinstance(self.avdb, AVdbClient):
                self.avdb.failed_download_ids = blocked
            # Fetch LTX articles & download history across ALL AVdb sites by keyword (ltx + sehuatang + x1080x...)
            try:
                ltx_articles = self.avdb.list_ltx_articles(ltx_keywords=self.ltx_search_kw)
            except TypeError:
                ltx_articles = self.avdb.list_ltx_articles()
            try:
                downloaded_history = self.avdb.list_ltx_downloaded_numbers(ltx_keywords=self.ltx_search_kw)
            except TypeError:
                downloaded_history = self.avdb.list_ltx_downloaded_numbers()
            self._log(
                f"[LTX] AVdb 全站 LTX 索引加载完成（关键词 {self.ltx_search_kw}）：可升级源 {len(ltx_articles)} 个番号，历史已下载 {len(downloaded_history)} 个番号"
            )
        else:
            ltx_articles = {}
            downloaded_history = set()
            src_names = "、".join(self.extra_sources.keys())
            self._log(f"[LTX] 未配置 AVdb，进入无 AVdb 独立洗版模式（数据源：{src_names}）")

        now_str = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        submitted_this_run = 0
        missing_direct_client = not self.dry_run and not self.avdb and self.offline_client is None
        if missing_direct_client:
            self._log("[LTX] 无 AVdb 正式洗版缺少 CloudDrive2 连接配置（请填写 CD2 地址与令牌，或安装配置 CloudDrive2Notify），本次仅执行在途验收，不推送新任务")

        for rule in self.rules:
            by_code = self._scan_library_by_code(rule)
            report.scanned_movies += len(by_code)

            # Phase A: check if any previously submitted upgrades have now landed cleanly
            self._phase_a_complete_landed_upgrades(rule, by_code, report)
            if missing_direct_client:
                continue

            # Phase B: scan for new upgradeable candidates
            for code, strms in sorted(by_code.items()):
                if self._is_excluded_prefix(code):
                    continue
                candidates = ltx_articles.get(code) or []
                if blocked:
                    allowed = []
                    for article in candidates:
                        identity = resource_identity(article.get("magnet") or "")
                        if identity not in blocked and (identity or code not in failed_codes):
                            allowed.append(article)
                    candidates = allowed
                if candidates:
                    art = {**candidates[0], "source": "AVdb", "raw_link": ""}
                elif self.extra_sources:
                    extra_art = self._pick_extra_source_article(code, blocked)
                    if not extra_art:
                        continue
                    art = extra_art
                else:
                    continue

                # Skip if already tracked in active/finished state
                existing = self.store.get(code)
                if existing and existing.get("status") in ("SUBMITTED", "COMPLETED"):
                    report.skipped_history += 1
                    continue
                if art.get("raw_link") and existing and existing.get("status") == "REVIEW":
                    report.skipped_history += 1
                    continue
                if code in downloaded_history:
                    report.skipped_history += 1
                    continue

                versions = [
                    classify_movie_version(p.name, self.already_ltx_kw, self.old_crack_kw)
                    for p in strms
                ]
                if "ltx" in versions:
                    report.skipped_already_ltx += 1
                    continue

                primary_strm = strms[0]
                is_old_crack = "old_crack" in versions

                if not is_old_crack:
                    if not self.upgrade_censored:
                        continue
                    reason = "censored"
                    reason_cn = "有码未破解"
                else:
                    if not self.upgrade_old_crack:
                        continue
                    # Date cutoff check for old_crack items
                    if self.cutoff_epoch is not None:
                        dates: List[int] = []
                        missing_any = False
                        for sp in strms:
                            ts, src = self._resolve_added_date(rule, sp)
                            if ts is None:
                                missing_any = True
                            else:
                                dates.append(ts)
                        if missing_any or not dates:
                            report.review_items += 1
                            self.store.upsert(
                                code=code,
                                zone_name=rule.name,
                                reason="old_crack",
                                status="REVIEW",
                                old_library_path=str(primary_strm),
                                detail="老破解片缺少入库时间，转人工复核（未自动推送）",
                            )
                            continue
                        if min(dates) >= self.cutoff_epoch:
                            report.skipped_post_cutoff += 1
                            continue
                        if max(dates) >= self.cutoff_epoch:
                            report.review_items += 1
                            self.store.upsert(
                                code=code,
                                zone_name=rule.name,
                                reason="old_crack",
                                status="REVIEW",
                                old_library_path=str(primary_strm),
                                detail=f"同番号多文件入库时间跨越分界线 {self.cutoff_date}，转人工复核",
                            )
                            continue
                    reason = "old_crack"
                    reason_cn = (
                        f"老破解（早于 {self.cutoff_date} 入库）"
                        if self.cutoff_date
                        else "老破解版"
                    )

                report.candidates_found += 1
                source_name = str(art.get("source") or "AVdb")
                raw_link = str(art.get("raw_link") or "")
                res_id = str(art.get("resource_id") or resource_identity(art.get("magnet") or ""))
                meta = read_movie_nfo_meta(primary_strm, code=code)
                upgrade_label = "老破解 → LTX" if reason == "old_crack" else "有码 → LTX"
                idx_entry = self.index.lookup_by_library_path(str(primary_strm)) or {}
                old_inbox = idx_entry.get("inbox_path") or ""
                old_cloud = idx_entry.get("cloud_path") or ""
                if not old_cloud:
                    # Legacy library movie not in inbox hardlink index: snapshot its exact 115 path before wash!
                    try:
                        raw_strm = primary_strm.read_text(encoding="utf-8", errors="ignore")
                        old_cloud = parse_cloud_path_from_strm(
                            raw_strm,
                            rule.cloud_inbox,
                            allowed_root=derive_cloud_media_root(rule.cloud_inbox),
                        ) or ""
                    except OSError:
                        old_cloud = ""

                src_suffix = f"，来源 {source_name}" if source_name != "AVdb" else ""
                if submitted_this_run >= self.batch_limit:
                    self.store.upsert(
                        code=code,
                        zone_name=rule.name,
                        reason=reason,
                        status="CANDIDATE",
                        old_library_path=str(primary_strm),
                        old_inbox_path=old_inbox,
                        old_cloud_path=old_cloud,
                        avdb_tid=art["tid"],
                        avdb_title=art["title"],
                        detail=f"命中 {reason_cn}{src_suffix}，等待下一批次推送（当前批次上限 {self.batch_limit} 部）",
                    )
                    continue

                if self.dry_run:
                    submitted_this_run += 1
                    report.dry_would_submit += 1
                    detail = (
                        f"演练命中（{reason_cn}，来源 {source_name}）：拟推 {source_name} 至 {rule.cloud_staging}"
                        if raw_link
                        else f"演练命中（{reason_cn}）：拟推 AVdb tid={art['tid']} 至 {rule.cloud_staging}"
                    )
                    self.store.upsert(
                        code=code,
                        zone_name=rule.name,
                        reason=reason,
                        status="CANDIDATE",
                        old_library_path=str(primary_strm),
                        old_inbox_path=old_inbox,
                        old_cloud_path=old_cloud,
                        avdb_tid=art["tid"],
                        avdb_title=art["title"],
                        detail=detail,
                    )
                    report.events.append(
                        {
                            "time": now_str,
                            "code": code,
                            "status": "DRY_SUBMIT",
                            "detail": detail,
                            "actors": meta["actors"],
                            "release_date": meta["release_date"],
                            "reason": reason,
                            "upgrade_label": upgrade_label,
                            "tid": art["tid"],
                            "source": source_name,
                        }
                    )
                    continue

                try:
                    via_cd2_direct = False
                    if raw_link:
                        if self.avdb:
                            self.avdb.submit_snapshot(
                                code=code,
                                link=raw_link,
                                downloader=self.downloader,
                                save_path=rule.cloud_staging,
                            )
                        elif self.offline_client:
                            if submitted_this_run > 0 and self.direct_submit_delay > 0:
                                time.sleep(self.direct_submit_delay)
                            self.offline_client.add_offline_files(raw_link, rule.cloud_staging)
                            via_cd2_direct = True
                        else:
                            raise RuntimeError("缺少 AVdb 或 CloudDrive2 离线下载配置")
                    else:
                        self.avdb.submit_download(
                            tid=art["tid"],
                            downloader=self.downloader,
                            save_path=rule.cloud_staging,
                        )
                    submitted_this_run += 1
                    report.submitted += 1
                    if raw_link:
                        via_label = "CloudDrive2 直推" if via_cd2_direct else "AVdb 通道"
                        detail = f"已推送 LTX 破解版下载（{reason_cn}，来源 {source_name} · {via_label}）→ {rule.cloud_staging}"
                    else:
                        detail = f"已推送 LTX 破解版下载（{reason_cn}，tid={art['tid']}）→ {rule.cloud_staging}"
                    self.store.upsert(
                        code=code,
                        zone_name=rule.name,
                        reason=reason,
                        status="SUBMITTED",
                        resource_id=res_id,
                        old_library_path=str(primary_strm),
                        old_inbox_path=old_inbox,
                        old_cloud_path=old_cloud,
                        avdb_tid=art["tid"],
                        avdb_title=art["title"],
                        submitted_at=now_str,
                        detail=detail,
                    )
                    report.events.append(
                        {
                            "time": now_str,
                            "code": code,
                            "status": "SUBMITTED",
                            "detail": detail,
                            "actors": meta["actors"],
                            "release_date": meta["release_date"],
                            "reason": reason,
                            "upgrade_label": upgrade_label,
                            "tid": art["tid"],
                            "source": source_name,
                        }
                    )
                    tag = (
                        f"source={source_name} via={'CD2' if via_cd2_direct else 'AVdb'}"
                        if raw_link
                        else f"tid={art['tid']}"
                    )
                    self._log(f"[LTX] SUBMITTED {code} {tag} -> {rule.cloud_staging}")
                except Exception as exc:
                    report.errors += 1
                    if raw_link:
                        channel = "AVdb" if self.avdb else "CloudDrive2"
                        detail = f"推送 {source_name}（{channel}）未获明确回执，请核对下载器，未自动重试：{exc}"
                        fail_status = "REVIEW"
                    else:
                        detail = f"推送 AVdb 下载失败：{exc}"
                        fail_status = "FAILED"
                    self.store.upsert(
                        code=code,
                        zone_name=rule.name,
                        reason=reason,
                        status=fail_status,
                        old_library_path=str(primary_strm),
                        old_inbox_path=old_inbox,
                        old_cloud_path=old_cloud,
                        avdb_tid=art["tid"],
                        avdb_title=art["title"],
                        detail=detail,
                    )
                    report.events.append(
                        {
                            "time": now_str,
                            "code": code,
                            "status": "FAILED",
                            "detail": detail,
                            "actors": meta["actors"],
                            "release_date": meta["release_date"],
                            "reason": reason,
                            "upgrade_label": upgrade_label,
                            "tid": art["tid"],
                            "source": source_name,
                        }
                    )
                    self._log(f"[LTX] {fail_status} {code}: {exc}")

        return report
