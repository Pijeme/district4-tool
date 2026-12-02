"""Private Media Studio backups, offline recovery staging and release metadata."""
import argparse
import base64
from contextlib import closing
from datetime import datetime, timezone
import hashlib
import json
import logging
import os
from pathlib import Path
import re
import shutil
import sqlite3
import tempfile
import threading
import time
from urllib.parse import urlsplit
import uuid
import zipfile

from runtime_config import data_path, background_job_slot
import media_studio_lyrics as library

LOG=logging.getLogger(__name__)
NAMES=("media_studio_lyrics.db","media_studio_accounts.db")
REQUIRED={
    NAMES[0]:{"media_songs","media_import"},
    NAMES[1]:{"devices","setlists","attempts"},
}
BACKUP_NAME=re.compile(r"media-studio-\d{8}T\d{6}Z-[a-f0-9]{8}\.zip")
MAX_ARCHIVE=64*1024*1024
MAX_MEMBER=256*1024*1024
LOCK=threading.Lock()
_state={"running":False,"message":""}
_next_check=0


def root():
    folder=Path(data_path("backups"))/"media_studio"
    folder.mkdir(parents=True,exist_ok=True,mode=0o700)
    return folder


def utc():
    return datetime.now(timezone.utc)


def digest(path):
    h=hashlib.sha256()
    with open(path,"rb") as handle:
        for block in iter(lambda:handle.read(1024*1024),b""):
            h.update(block)
    return h.hexdigest()


def atomic_json(path,value):
    path=Path(path)
    fd,tmp=tempfile.mkstemp(prefix=".media-",dir=path.parent)
    try:
        with os.fdopen(fd,"w",encoding="utf-8") as handle:
            json.dump(value,handle,ensure_ascii=False,sort_keys=True)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp,path)
    finally:
        if os.path.exists(tmp):
            os.unlink(tmp)


def release_path():
    return Path(data_path("media_studio_release.json"))


def latest_release(path=None):
    path=Path(path or release_path())
    if not path.is_file():
        return None
    return validate_release(json.loads(path.read_text(encoding="utf-8")))


def validate_release(value):
    if not isinstance(value,dict):
        raise ValueError("Invalid release.")
    version,url,sha,notes=(value.get(k,"") for k in ("version","url","sha256","notes"))
    if not all(isinstance(x,str) for x in (version,url,sha,notes)):
        raise ValueError("Invalid release fields.")
    if not re.fullmatch(r"(0|[1-9]\d{0,5})\.(0|[1-9]\d{0,5})\.(0|[1-9]\d{0,5})",version):
        raise ValueError("Use a version such as 1.2.3.")
    parsed=urlsplit(url)
    prefix="/Pijeme/IOWO-Media-Studio/releases/download/"
    if parsed.scheme!="https" or parsed.netloc.lower()!="github.com" or not parsed.path.startswith(prefix) or not re.fullmatch(r"[A-Za-z0-9._-]+/[A-Za-z0-9._-]+\.(exe|msi)",parsed.path[len(prefix):],re.I) or parsed.query or parsed.fragment:
        raise ValueError("Use an HTTPS installer asset from the IOWO-Media-Studio GitHub releases.")
    if not re.fullmatch(r"[0-9a-fA-F]{64}",sha) or len(notes)>4000:
        raise ValueError("Enter a valid SHA-256 and release notes (up to 4,000 characters).")
    return {"version":version,"url":url,"sha256":sha.lower(),"notes":notes,"require_user_confirmation":True,"require_signature":True}


def publish_release(value,path=None):
    release=validate_release(value)
    path=Path(path or release_path())
    with background_job_slot(path,"media-studio-release"):
        old=latest_release(path)
        if old and tuple(map(int,release["version"].split(".")))<=tuple(map(int,old["version"].split("."))):
            raise ValueError("Publish a strictly newer version.")
        atomic_json(path,release)
    return release


def check_database(path,name):
    with closing(sqlite3.connect(Path(path).resolve().as_uri()+"?mode=ro",uri=True,timeout=10)) as db:
        if db.execute("PRAGMA quick_check").fetchone()[0]!="ok":
            raise ValueError("SQLite integrity check failed.")
        tables={r[0] for r in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        if not REQUIRED[name]<=tables:
            raise ValueError("Required database tables are missing.")


def list_backups(folder=None):
    folder=Path(folder or root())
    return sorted([p for p in folder.iterdir() if p.is_file() and not p.is_symlink() and BACKUP_NAME.fullmatch(p.name)],key=lambda p:p.name,reverse=True)


def drive_configured():
    return bool(os.getenv("MEDIA_STUDIO_BACKUP_URL") and os.getenv("MEDIA_STUDIO_BACKUP_TOKEN") and os.getenv("MEDIA_STUDIO_BACKUP_KEY"))


def upload_encrypted(path):
    # Apps Script executes as the Drive owner, not the read-only service account.
    # Authenticated encryption protects account records and setlists off-site.
    from cryptography.fernet import Fernet
    import requests
    url=os.environ["MEDIA_STUDIO_BACKUP_URL"]
    parsed=urlsplit(url)
    if parsed.scheme!="https" or parsed.netloc!="script.google.com" or not re.fullmatch(r"/macros/s/[A-Za-z0-9_-]+/exec",parsed.path) or parsed.query or parsed.fragment:
        raise ValueError("Invalid private backup script URL.")
    key=os.environ["MEDIA_STUDIO_BACKUP_KEY"].encode("ascii")
    if path.stat().st_size>6*1024*1024:
        raise ValueError("Archive exceeds the configured off-site upload limit.")
    encrypted=Fernet(key).encrypt(path.read_bytes()).decode("ascii")
    response=requests.post(url,json={"purpose":"media_studio_backup","token":os.environ["MEDIA_STUDIO_BACKUP_TOKEN"],
                                    "name":path.name+".fernet","ciphertext":encrypted,
                                    "sha256":hashlib.sha256(encrypted.encode("ascii")).hexdigest()},timeout=(10,90))
    response.raise_for_status()
    result=response.json()
    if not isinstance(result,dict) or result.get("ok") is not True:
        raise ValueError("Drive backup upload was not acknowledged.")
    return True


def create_backup(folder=None,sources=None,offsite=True):
    folder=Path(folder or root())
    folder.mkdir(parents=True,exist_ok=True,mode=0o700)
    sources=sources or {name:Path(data_path(name)) for name in NAMES}
    with background_job_slot(folder/"backup","media-studio-backup"):
        name="media-studio-"+utc().strftime("%Y%m%dT%H%M%SZ")+"-"+uuid.uuid4().hex[:8]+".zip"
        target=folder/name
        with tempfile.TemporaryDirectory(prefix=".work-",dir=folder) as work:
            work=Path(work)
            files={}
            for name in NAMES:
                source=Path(sources.get(name,""))
                if not source.is_file():
                    if name==NAMES[0]:
                        raise ValueError("Import Master Lyrics before backing up.")
                    continue
                dest=work/name
                with closing(sqlite3.connect(source.resolve().as_uri()+"?mode=ro",uri=True,timeout=10)) as src, closing(sqlite3.connect(dest)) as dst:
                    src.backup(dst,pages=128,sleep=.02)
                check_database(dest,name)
                files[name]={"sha256":digest(dest),"bytes":dest.stat().st_size}
            manifest={"schema":1,"created":utc().isoformat(),"files":files}
            temp=work/"archive.zip"
            with zipfile.ZipFile(temp,"w",compression=zipfile.ZIP_DEFLATED,compresslevel=6) as z:
                z.writestr("manifest.json",json.dumps(manifest,sort_keys=True))
                for name in files:
                    z.write(work/name,name)
            if temp.stat().st_size>MAX_ARCHIVE:
                raise ValueError("Backup exceeds maximum supported archive size.")
            os.chmod(temp,0o600)
            os.replace(temp,target)
        result={"name":target.name,"created":manifest["created"],"files":list(files),"drive":"not configured"}
        if offsite and drive_configured():
            try:
                upload_encrypted(target)
                result["drive"]="uploaded"
            except Exception:
                LOG.warning("Media Studio encrypted off-site upload failed; local backup retained")
                result["drive"]="failed; local backup retained"
        # Local rolling retention only; off-site copies are never silently deleted.
        for old in list_backups(folder)[30:]:
            old.unlink()
        atomic_json(folder/"latest.json",result)
        return result


def status(folder=None):
    folder=Path(folder or root())
    items=list_backups(folder)
    latest={}
    try:
        latest=json.loads((folder/"latest.json").read_text(encoding="utf-8"))
    except (OSError,ValueError):
        pass
    with LOCK:
        state=dict(_state)
    return {"files":[p.name for p in items],"latest":latest,"drive_configured":drive_configured(),**state}


def start_backup(force=False):
    global _next_check
    with LOCK:
        now=time.time()
        if _state["running"] or (not force and now<_next_check):
            return False
        _next_check=now+1800
        if not force:
            items=list_backups()
            if items and now-items[0].stat().st_mtime<86400:
                return False
            if not Path(library.database_path()).is_file():
                return False
        _state.update(running=True,message="Creating consistent SQLite snapshots.")
        def run():
            try:
                result=create_backup()
                message="Backup saved: "+result["name"]+"; Drive: "+result["drive"]
            except Exception:
                LOG.exception("Media Studio local backup failed")
                message="Backup failed. Existing backups and live databases were retained."
            with LOCK:
                _state.update(running=False,message=message)
        threading.Thread(target=run,name="media-studio-backup",daemon=True).start()
    return True


def stage_recovery(archive,destination):
    """Validate and stage only. Never overwrite running website databases."""
    archive=Path(archive)
    destination=Path(destination)
    if archive.stat().st_size>MAX_ARCHIVE:
        raise ValueError("Backup exceeds maximum supported archive size.")
    # Destination must be a new directory, never the live data directory.
    destination.mkdir(parents=False,exist_ok=False,mode=0o700)
    try:
        with zipfile.ZipFile(archive) as z:
            names=z.namelist()
            if len(names)!=len(set(names)) or set(names)-{"manifest.json",*NAMES} or "manifest.json" not in names:
                raise ValueError("Unexpected archive contents.")
            if z.getinfo("manifest.json").file_size>16384:
                raise ValueError("Invalid backup manifest.")
            manifest=json.loads(z.read("manifest.json"))
            files=manifest["files"]
            if manifest.get("schema")!=1 or not isinstance(files,dict) or NAMES[0] not in files or set(files)!=set(names)-{"manifest.json"}:
                raise ValueError("Invalid backup manifest.")
            for name,entry in files.items():
                info=z.getinfo(name)
                if info.file_size>MAX_MEMBER or info.file_size!=entry["bytes"]:
                    raise ValueError("Backup size mismatch.")
                dest=destination/name
                with z.open(info) as inp, open(dest,"xb") as out:
                    shutil.copyfileobj(inp,out)
                os.chmod(dest,0o600)
                if digest(dest)!=entry["sha256"]:
                    raise ValueError("Backup checksum mismatch.")
                check_database(dest,name)
                # Never revive device tokens that may have been revoked since backup.
                if name==NAMES[1]:
                    with closing(sqlite3.connect(dest)) as db,db:
                        db.execute("UPDATE devices SET revoked=1")
        return manifest
    except Exception:
        shutil.rmtree(destination)
        raise


def decrypt_backup(source,dest,key):
    from cryptography.fernet import Fernet
    source=Path(source)
    if source.stat().st_size>10*1024*1024:
        raise ValueError("Encrypted backup exceeds maximum size.")
    plain=Fernet(key.encode("ascii")).decrypt(source.read_bytes())
    with open(dest,"xb") as handle:
        os.chmod(dest,0o600)
        handle.write(plain)


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    sub=parser.add_subparsers(dest="action",required=True)
    sub.add_parser("backup")
    restore=sub.add_parser("stage-recovery")
    restore.add_argument("archive");restore.add_argument("destination")
    decrypt=sub.add_parser("decrypt")
    decrypt.add_argument("source");decrypt.add_argument("destination")
    args=parser.parse_args()
    if args.action=="backup":
        print(json.dumps(create_backup(),indent=2))
    elif args.action=="stage-recovery":
        print(json.dumps(stage_recovery(args.archive,args.destination),indent=2))
    else:
        decrypt_backup(args.source,args.destination,os.environ["MEDIA_STUDIO_BACKUP_KEY"])


if __name__=="__main__":
    main()
