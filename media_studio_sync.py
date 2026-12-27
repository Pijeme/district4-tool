"""Authenticated Master Lyrics synchronization, independent of Drive credentials."""
from contextlib import closing, contextmanager
import hashlib
import json
import re
import sqlite3
from pathlib import Path
import media_studio_lyrics as library

LANGUAGES = library.LANGUAGES
MAX_BATCH = 40

class SharingDisabled(ValueError):
    pass

class CatalogChanged(ValueError):
    pass

class CatalogUnavailable(ValueError):
    pass


@contextmanager
def snapshot(path=None):
    path = Path(path or library.database_path()).resolve()
    if not path.is_file():
        raise CatalogUnavailable("Master Lyrics have not been imported.")
    with closing(sqlite3.connect(path.as_uri()+"?mode=ro",uri=True,timeout=10)) as db:
        db.row_factory = sqlite3.Row
        db.execute("BEGIN")
        if not db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='media_songs'").fetchone():
            raise CatalogUnavailable("Master Lyrics are unavailable.")
        yield db


def sharing_enabled(db):
    # Sharing of the existing catalog is enabled by default for activated churches.
    # This setting is deliberately separate from the historical import metadata.
    if db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='media_sharing'").fetchone():
        row = db.execute("SELECT enabled FROM media_sharing WHERE id=1").fetchone()
        if row:
            return bool(row[0])
    return True


def set_sharing(db, enabled):
    db.execute("CREATE TABLE IF NOT EXISTS media_sharing (id INTEGER PRIMARY KEY CHECK(id=1), enabled INTEGER NOT NULL CHECK(enabled IN (0,1)))")
    db.execute("INSERT INTO media_sharing(id,enabled) VALUES (1,?) ON CONFLICT(id) DO UPDATE SET enabled=excluded.enabled",(int(bool(enabled)),))


def status(path=None):
    try:
        with snapshot(path) as db:
            enabled=sharing_enabled(db)
            counts=dict(db.execute("SELECT language,count(*) FROM media_songs GROUP BY language").fetchall())
            return {"distribution_enabled":enabled,"available_counts":{lang:counts.get(lang,0) if enabled else 0 for lang in LANGUAGES}}
    except (CatalogUnavailable,sqlite3.Error):
        return {"distribution_enabled":False,"available_counts":{lang:0 for lang in LANGUAGES}}


def selected_languages(value=None):
    if value is None:
        return list(LANGUAGES)
    if not isinstance(value,list) or not value or len(value)>len(LANGUAGES) or not all(isinstance(x,str) and x in LANGUAGES for x in value) or len(set(value))!=len(value):
        raise ValueError("Choose Cebuano, English, Tagalog, or all three.")
    return [lang for lang in LANGUAGES if lang in value]


def revision(payload):
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def manifest(languages=None,path=None):
    langs=selected_languages(languages)
    with snapshot(path) as db:
        if not sharing_enabled(db):
            raise SharingDisabled("Master Lyrics sharing is paused.")
        placeholders=",".join("?" for _ in langs)
        rows=db.execute("SELECT song_id,language,payload FROM media_songs WHERE language IN ("+placeholders+") ORDER BY song_id",langs)
        songs=[{"song_id":row["song_id"],"language":row["language"],"revision":revision(row["payload"])} for row in rows]
        digest=hashlib.sha256(json.dumps([langs,songs],ensure_ascii=False,separators=(",",":"),sort_keys=True).encode()).hexdigest()
        push_version,published_at=0,""
        if db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='media_publish_state'").fetchone():
            pub=db.execute("SELECT push_version,published_at FROM media_publish_state WHERE id=1").fetchone()
            if pub:
                push_version,published_at=int(pub["push_version"]),str(pub["published_at"] or "")
        return {"schema_version":1,"catalog_revision":digest,"push_version":push_version,"published_at":published_at,"languages":langs,"songs":songs,"counts":{lang:sum(s["language"]==lang for s in songs) for lang in langs}}


def download(languages,items,path=None):
    langs=selected_languages(languages)
    if not isinstance(items,list) or not 1<=len(items)<=MAX_BATCH:
        raise ValueError("Request between 1 and 40 songs.")
    ids=set()
    for item in items:
        if not isinstance(item,dict):
            raise ValueError("Invalid song reference.")
        sid,rev=item.get("song_id"),item.get("revision")
        if not isinstance(sid,str) or not 1<=len(sid)<=200 or sid in ids or not isinstance(rev,str) or not re.fullmatch("[a-f0-9]{64}",rev):
            raise ValueError("Invalid or repeated song reference.")
        ids.add(sid)
    with snapshot(path) as db:
        if not sharing_enabled(db):
            raise SharingDisabled("Master Lyrics sharing is paused.")
        result=[]
        for item in items:
            row=db.execute("SELECT language,payload FROM media_songs WHERE song_id=?",(item["song_id"],)).fetchone()
            if not row or row["language"] not in langs or revision(row["payload"])!=item["revision"]:
                raise CatalogChanged("Catalog changed. Refresh the manifest and retry.")
            result.append({"song_id":item["song_id"],"revision":item["revision"],"song":json.loads(row["payload"])})
        return {"schema_version":1,"songs":result}
