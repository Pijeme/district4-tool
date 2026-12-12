"""Owner-only Media Studio staging importer. No church-facing download API."""
import hashlib
import json
import logging
import os
import re
import sqlite3
import threading
import unicodedata
from collections import Counter
from contextlib import closing
from datetime import datetime, timezone
from difflib import SequenceMatcher
from pathlib import Path

from runtime_config import data_path, google_credentials

LANGUAGES = ("Cebuano", "English", "Tagalog")
MANIFEST_ID = "1I68_O-uPLr4Xp3iQiPNtDlB3RqB3Vejo"
MASTER_ID = "1bqyOqbgnsUdjdh8uCq-d1eUglguBHc9t"
SCOPES = ["https://www.googleapis.com/auth/drive.readonly"]
MAX_BYTES = 32 * 1024 * 1024
_lock = threading.Lock()
_job = {"state": "idle", "message": ""}


def database_path():
    return data_path("media_studio_lyrics.db")


def normalized(value):
    return " ".join(re.findall(r"[^\W_]+", unicodedata.normalize("NFKC", value).casefold()))


def signature(value):
    return hashlib.sha256(normalized(value).encode()).hexdigest()


def _download(session, file_id, limit):
    if not re.fullmatch(r"[A-Za-z0-9_-]+", file_id):
        raise ValueError("Invalid Drive file ID")
    url = "https://www.googleapis.com/drive/v3/files/" + file_id
    with session.get(url, params={"alt": "media", "supportsAllDrives": "true"},
                     stream=True, timeout=(5, 20)) as response:
        response.raise_for_status()
        data = bytearray()
        for chunk in response.iter_content(chunk_size=65536):
            data.extend(chunk)
            if len(data) > limit:
                raise ValueError("Drive file exceeds import limit")
    return bytes(data)


def _json(raw):
    result = json.loads(raw.decode("utf-8-sig"))
    if not isinstance(result, dict):
        raise ValueError("Expected JSON object")
    return result


def prepare_import(manifest_raw, master_raw):
    manifest = _json(manifest_raw)
    if manifest.get("manifestVersion") != 1 or manifest.get("lyricsSchemaVersion") != 1:
        raise ValueError("Unsupported manifest")
    release = manifest.get("release")
    if not isinstance(release, str) or not release or len(release) > 128:
        raise ValueError("Invalid release")
    entry = manifest["files"]["master_lyrics.json"]
    digest = hashlib.sha256(master_raw).hexdigest()
    if entry["sizeBytes"] != len(master_raw) or entry["sha256"] != digest:
        raise ValueError("Master file size or SHA-256 does not match manifest")
    master = _json(master_raw)
    if master.get("schemaVersion") != 1:
        raise ValueError("Unsupported song schema")
    groups = master["songsByLanguage"]
    if set(groups) != set(LANGUAGES):
        raise ValueError("Unexpected language groups")
    rows = []
    ids = set()
    counts = Counter()
    for language in LANGUAGES:
        if not isinstance(groups[language], list):
            raise ValueError("Invalid language pack")
        for song in groups[language]:
            sid, title, artist = (song[k] for k in ("songId", "title", "artist"))
            if any(not isinstance(v, str) or not v.strip() for v in (sid, title, artist)):
                raise ValueError("Missing song metadata")
            if sid in ids or song["language"] != language:
                raise ValueError("Duplicate song ID or inconsistent language")
            ids.add(sid)
            sections, arrangement = song["sections"], song["arrangement"]
            if not isinstance(sections, list) or not sections or not isinstance(arrangement, list) or not arrangement:
                raise ValueError("Missing sections or arrangement")
            section_ids = set()
            lines = []
            for section in sections:
                key = section["id"]
                if not isinstance(key, str) or not key or key in section_ids:
                    raise ValueError("Invalid section ID")
                section_ids.add(key)
                lyrics = section["lyrics"]
                if not isinstance(lyrics, list) or not all(isinstance(line, str) for line in lyrics):
                    raise ValueError("Invalid section lyrics")
                lines.extend(lyrics)
            if not all(isinstance(key, str) and key in section_ids for key in arrangement):
                raise ValueError("Invalid arrangement reference")
            lyric_text = "\n".join(lines)
            rows.append((sid, title, artist, language, normalized(title),
                         normalized(artist), signature(lyric_text), lyric_text,
                         json.dumps(song, ensure_ascii=False, separators=(",", ":"))))
            counts[language] += 1
    if not rows or len(rows) != entry["songCount"] or dict(counts) != entry["languages"]:
        raise ValueError("Song counts do not match manifest")
    return release, digest, rows


def install_import(manifest_raw, master_raw, path=None):
    release, digest, rows = prepare_import(manifest_raw, master_raw)
    path = path or database_path()
    with closing(sqlite3.connect(path, timeout=10)) as db, db:
        db.execute("PRAGMA journal_mode=WAL")
        db.execute("CREATE TABLE IF NOT EXISTS media_songs (song_id TEXT PRIMARY KEY, title TEXT NOT NULL, artist TEXT NOT NULL, language TEXT NOT NULL, title_key TEXT NOT NULL, artist_key TEXT NOT NULL, lyric_hash TEXT NOT NULL, lyric_text TEXT NOT NULL, payload TEXT NOT NULL)")
        db.execute("CREATE INDEX IF NOT EXISTS media_songs_title ON media_songs(language,title_key)")
        db.execute("CREATE INDEX IF NOT EXISTS media_songs_artist ON media_songs(language,artist_key)")
        db.execute("CREATE INDEX IF NOT EXISTS media_songs_hash ON media_songs(lyric_hash)")
        db.execute("CREATE TABLE IF NOT EXISTS media_import (id INTEGER PRIMARY KEY CHECK(id=1), release TEXT NOT NULL, sha256 TEXT NOT NULL, imported_at TEXT NOT NULL, distribution_enabled INTEGER NOT NULL DEFAULT 0 CHECK(distribution_enabled=0))")
        db.execute("BEGIN IMMEDIATE")
        db.execute("DELETE FROM media_songs")
        db.executemany("INSERT INTO media_songs VALUES (?,?,?,?,?,?,?,?,?)", rows)
        from media_studio_admin import restore_overrides
        restore_overrides(db)
        from media_studio_dedup import suppress_archived
        suppress_archived(db)
        db.execute("INSERT OR REPLACE INTO media_import VALUES (1,?,?,?,0)",
                   (release, digest, datetime.now(timezone.utc).isoformat()))
        total = db.execute("SELECT count(*) FROM media_songs").fetchone()[0]
    return total


def import_from_drive(path=None):
    from google.auth.transport.requests import AuthorizedSession
    credentials = google_credentials("service_account.json", scopes=SCOPES)
    with AuthorizedSession(credentials) as session:
        manifest = _download(session, os.getenv("MEDIA_STUDIO_MANIFEST_ID") or MANIFEST_ID, 256 * 1024)
        master = _download(session, os.getenv("MEDIA_STUDIO_MASTER_ID") or MASTER_ID, MAX_BYTES)
    return install_import(manifest, master, path)


def database_status(path=None):
    path = Path(path or database_path())
    result = {"total": 0, "languages": {lang: 0 for lang in LANGUAGES},
              "artists": 0, "release": "", "imported_at": "", "error": ""}
    if not path.is_file():
        return result
    try:
        with closing(sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True, timeout=3)) as db:
            db.row_factory = sqlite3.Row
            row = db.execute("SELECT release, imported_at FROM media_import WHERE id=1").fetchone()
            if row:
                result.update(dict(row))
                result["languages"].update(dict(db.execute("SELECT language, count(*) FROM media_songs GROUP BY language").fetchall()))
                result["total"] = sum(result["languages"].values())
                result["artists"] = db.execute("SELECT count(DISTINCT artist_key) FROM media_songs").fetchone()[0]
    except sqlite3.Error:
        result["error"] = "Database not yet available; retry or run import."
    return result


def find_duplicates(title, lyrics="", language="", path=None):
    """Conservative candidates only, never merge or remove songs."""
    path = Path(path or database_path())
    if not path.is_file():
        return []
    title_key, words = normalized(title), normalized(lyrics).split()
    def grams(tokens):
        return {tuple(tokens[i:i+3]) for i in range(len(tokens)-2)}
    sample = grams(words)
    matches = []
    with closing(sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True, timeout=3)) as db:
        sql = "SELECT song_id,title,artist,language,title_key,lyric_hash,lyric_text FROM media_songs"
        rows = db.execute(sql + (" WHERE language=?" if language else ""), (language,) if language else ())
        for sid, name, artist, lang, key, digest, text in rows:
            title_score = SequenceMatcher(None, title_key, key, autojunk=False).ratio() if title_key else 0
            lyric_score = 0
            if words:
                if signature(lyrics) == digest:
                    lyric_score = 1
                elif sample:
                    other = grams(normalized(text).split())
                    lyric_score = len(sample & other) / max(1, len(sample | other))
            if title_score >= .80 or lyric_score >= .55:
                matches.append({"song_id": sid, "title": name, "artist": artist, "language": lang,
                                "title_score": round(title_score*100), "lyric_score": round(lyric_score*100)})
    return sorted(matches, key=lambda item: max(item["title_score"], item["lyric_score"]), reverse=True)[:30]


def job_status():
    with _lock:
        return dict(_job)


def start_import():
    # One process and threaded Gunicorn (existing project configuration).
    with _lock:
        if _job["state"] == "running":
            return False
        _job.update(state="running", message="Downloading and validating the private Drive release.")
        def run():
            try:
                count = import_from_drive()
                state, message = "success", f"Imported {count:,} songs into the staging database."
            except Exception:
                logging.getLogger(__name__).exception("Media Studio import failed")
                state, message = "error", "Import failed. Check server Google credentials, Drive access and manifest integrity. Existing committed songs were not replaced."
            with _lock:
                _job.update(state=state, message=message)
        try:
            threading.Thread(target=run, name="media-studio-import", daemon=True).start()
        except Exception:
            _job.update(state="error", message="Unable to start import. Try again.")
            raise
    return True


if __name__ == "__main__":
    print(f"Imported {import_from_drive():,} staging songs.")
