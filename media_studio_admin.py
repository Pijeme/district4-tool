"""Owner-only lyrics administration. Submissions and overrides stay private."""
from contextlib import closing, contextmanager
from datetime import datetime, timezone
import hashlib
import json
import os
import re
import secrets
import sqlite3
import uuid
from pathlib import Path

from flask import Blueprint, abort, flash, make_response, redirect, render_template, request, url_for
import media_studio_lyrics as library

KEY = re.compile(r"[A-Za-z0-9_-]{1,80}")
HEADER = re.compile(r"\[([A-Za-z0-9_-]{1,80})\s*\|\s*([a-z]{1,30})\s*\|\s*([^\]\r\n]{1,100})\]")
DRIVE_BACKUP_FOLDER_ID = os.getenv("MEDIA_STUDIO_BACKUP_DRIVE_FOLDER_ID") or "1dk3KGvzfVnNhnORu9obIFl3NZCitJlbV"


def now():
    return datetime.now(timezone.utc).isoformat()


def canonical(song):
    return json.dumps(song, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def revision(song):
    return hashlib.sha256(canonical(song).encode()).hexdigest()


def ensure_tables(db):
    # Do not use executescript: this runs inside the import transaction.
    db.execute("CREATE TABLE IF NOT EXISTS media_song_overrides (song_id TEXT PRIMARY KEY, payload TEXT NOT NULL, updated TEXT NOT NULL)")
    db.execute("CREATE TABLE IF NOT EXISTS media_song_history (id INTEGER PRIMARY KEY AUTOINCREMENT, song_id TEXT NOT NULL, action TEXT NOT NULL, before_json TEXT, after_json TEXT NOT NULL, changed TEXT NOT NULL)")
    db.execute("CREATE TABLE IF NOT EXISTS media_submissions (id TEXT PRIMARY KEY, account_id TEXT NOT NULL, username TEXT NOT NULL, request_id TEXT NOT NULL, payload TEXT NOT NULL, payload_hash TEXT NOT NULL, state TEXT NOT NULL DEFAULT 'pending', created TEXT NOT NULL, reviewed TEXT, result_song_id TEXT, note TEXT NOT NULL DEFAULT '', UNIQUE(account_id,request_id))")
    db.execute("CREATE INDEX IF NOT EXISTS media_submissions_state ON media_submissions(state,created)")
    db.execute("CREATE TABLE IF NOT EXISTS media_publish_state (id INTEGER PRIMARY KEY CHECK(id=1), published_revision TEXT NOT NULL DEFAULT '', published_at TEXT NOT NULL DEFAULT '', published_count INTEGER NOT NULL DEFAULT 0, push_version INTEGER NOT NULL DEFAULT 0)")
    db.execute("CREATE TABLE IF NOT EXISTS media_song_deletions (song_id TEXT PRIMARY KEY, title TEXT NOT NULL, deleted TEXT NOT NULL)")


@contextmanager
def connect(path=None):
    path = Path(path or library.database_path())
    if not path.is_file():
        raise ValueError("Import the initial Master Lyrics release first.")
    with closing(sqlite3.connect(str(path), timeout=10)) as db:
        db.row_factory = sqlite3.Row
        with db:
            ensure_tables(db)
            yield db


def fields(song):
    if not isinstance(song,dict):
        raise ValueError("Song must be an object.")
    title, artist, lang = (song.get(k) for k in ("title","artist","language"))
    if not isinstance(title,str) or not title.strip() or len(title)>300 or not isinstance(artist,str) or len(artist)>300 or lang not in library.LANGUAGES:
        raise ValueError("Enter a title, artist and supported language.")
    sections, arrangement = song.get("sections"), song.get("arrangement")
    if not isinstance(sections,list) or not 1<=len(sections)<=100 or not isinstance(arrangement,list) or not 1<=len(arrangement)<=400:
        raise ValueError("Provide sections and a valid arrangement.")
    cleaned, ids, size, sid_map = [], set(), 0, {}
    for idx, section in enumerate(sections):
        if not isinstance(section,dict):
            raise ValueError("Invalid section.")
        raw_sid = section.get("id")
        if not isinstance(raw_sid,str) or not raw_sid.strip() or len(raw_sid)>100:
            raise ValueError("Section IDs must be unique, with a type and label.")
        raw_sid = raw_sid.strip()
        if raw_sid in sid_map:
            raise ValueError("Section IDs must be unique, with a type and label.")
        if KEY.fullmatch(raw_sid):
            sid = raw_sid
        else:
            base = re.sub(r"[^A-Za-z0-9_-]+", "_", raw_sid).strip("_") or f"S{idx+1}"
            base = base[:72]
            sid = base
            n = 2
            while sid in ids:
                sid = f"{base}_{n}"
                n += 1
        raw_kind = section.get("type")
        kind = str(raw_kind).strip().lower() if isinstance(raw_kind,str) and raw_kind.strip() else "verse"
        raw_label = section.get("label")
        label = raw_label.strip() if isinstance(raw_label,str) and raw_label.strip() else raw_sid
        lines = section.get("lyrics")
        if sid in ids or not re.fullmatch("[a-z0-9_-]{1,30}",kind) or not label or len(label)>100:
            raise ValueError("Section IDs must be unique, with a type and label.")
        if not isinstance(lines,list) or len(lines)>200 or not all(isinstance(line,str) and len(line)<=500 and "\n" not in line and "\r" not in line for line in lines):
            raise ValueError("Invalid lyric lines.")
        size += sum(len(line) for line in lines)
        ids.add(sid)
        sid_map[raw_sid] = sid
        cleaned.append({"id":sid,"type":kind,"label":label,"lyrics":lines})
    mapped_arrangement = [sid_map[x.strip()] for x in arrangement if isinstance(x,str) and x.strip() in sid_map]
    if size>40000 or size==0 or len(mapped_arrangement)!=len(arrangement):
        raise ValueError("Lyrics or arrangement are invalid.")
    return {"title":title.strip(),"artist":artist.strip() or "Unknown Artist","language":lang,"sections":cleaned,"arrangement":mapped_arrangement}


def build_song(value, previous=None):
    song = dict(previous or {})
    song.update(fields(value))
    song.setdefault("songId",str(uuid.uuid4()))
    song.setdefault("id",song["songId"])
    for key in ("sourceUrls","labels","artistAliases","alternateTitles"):
        song.setdefault(key,[])
    song.setdefault("sourceUrl","")
    song["rightsStatus"]="not verified"
    song["sectionOrigin"]="owner edited"
    song["languageReviewed"]=True
    parts = {s["id"]:{"type":s["type"],"label":s["label"],"number":None,"lines":s["lyrics"]} for s in song["sections"]}
    song["parts"] = [parts[k] for k in song["arrangement"]]
    song["lyrics"] = "\n\n".join(parts[k]["label"]+":\n"+"\n".join(parts[k]["lines"]) for k in song["arrangement"])
    return song


def song_row(song):
    text = "\n".join(line for s in song["sections"] for line in s["lyrics"])
    return (song["songId"],song["title"],song["artist"],song["language"],library.normalized(song["title"]),
            library.normalized(song["artist"]),library.signature(text),text,canonical(song))


def restore_overrides(db):
    ensure_tables(db)
    rows = db.execute("SELECT payload FROM media_song_overrides").fetchall()
    db.executemany("INSERT OR REPLACE INTO media_songs VALUES (?,?,?,?,?,?,?,?,?)",[song_row(json.loads(r[0])) for r in rows])
    db.execute("DELETE FROM media_songs WHERE song_id IN (SELECT song_id FROM media_song_deletions)")


def delete_song(db,sid):
    previous = get(db,sid)
    if not previous:
        raise ValueError("Song was not found.")
    stamp = now()
    db.execute("DELETE FROM media_songs WHERE song_id=?",(sid,))
    db.execute("DELETE FROM media_song_overrides WHERE song_id=?",(sid,))
    db.execute("INSERT OR REPLACE INTO media_song_deletions(song_id,title,deleted) VALUES (?,?,?)",(sid,previous.get("title",""),stamp))
    db.execute("INSERT INTO media_song_history(song_id,action,before_json,after_json,changed) VALUES (?,?,?,?,?)",
               (sid,"delete",canonical(previous),"{}",stamp))
    return previous


def get(db,sid):
    row = db.execute("SELECT payload FROM media_songs WHERE song_id=?",(sid,)).fetchone()
    return json.loads(row[0]) if row else None


def save(db,value,sid="",expected="",action="edit"):
    previous = get(db,sid) if sid else None
    if sid and (not previous or revision(previous)!=expected):
        raise ValueError("This song changed. Reload it before saving.")
    song = build_song(value,previous)
    db.execute("INSERT OR REPLACE INTO media_songs VALUES (?,?,?,?,?,?,?,?,?)",song_row(song))
    payload = canonical(song)
    db.execute("INSERT OR REPLACE INTO media_song_overrides VALUES (?,?,?)",(song["songId"],payload,now()))
    db.execute("INSERT INTO media_song_history(song_id,action,before_json,after_json,changed) VALUES (?,?,?,?,?)",
               (song["songId"],action,canonical(previous) if previous else None,payload,now()))
    return song


def submit(account_id,username,request_id,value,path=None):
    if not isinstance(request_id,str) or not KEY.fullmatch(request_id):
        raise ValueError("Provide a unique request ID.")
    value=fields(value)
    payload=canonical(value)
    digest=hashlib.sha256(payload.encode()).hexdigest()
    with connect(path) as db:
        db.execute("BEGIN IMMEDIATE")
        old=db.execute("SELECT id,state,payload_hash,result_song_id FROM media_submissions WHERE account_id=? AND request_id=?",(account_id,request_id)).fetchone()
        if old:
            if old["payload_hash"]!=digest:
                raise ValueError("Request ID already used for a different song.")
            return {"submission_id":old["id"],"state":old["state"],"song_id":old["result_song_id"]}
        if db.execute("SELECT count(*) FROM media_submissions WHERE account_id=? AND state='pending'",(account_id,)).fetchone()[0]>=100:
            raise ValueError("Pending submission limit reached.")
        sid=str(uuid.uuid4())
        db.execute("INSERT INTO media_submissions(id,account_id,username,request_id,payload,payload_hash,created) VALUES (?,?,?,?,?,?,?)",
                   (sid,account_id,username,request_id,payload,digest,now()))
        return {"submission_id":sid,"state":"pending","song_id":None}


def submission_status(account_id,sid,path=None):
    with connect(path) as db:
        row=db.execute("SELECT id,state,result_song_id,note FROM media_submissions WHERE account_id=? AND id=?",(account_id,sid)).fetchone()
        return dict(row) if row else None


def catalog_digest(db):
    rows=db.execute("SELECT song_id,language,payload FROM media_songs ORDER BY song_id").fetchall()
    songs=[{"song_id":r["song_id"],"language":r["language"],"revision":hashlib.sha256(r["payload"].encode("utf-8")).hexdigest()} for r in rows]
    digest=hashlib.sha256(json.dumps(songs,ensure_ascii=False,separators=(",",":"),sort_keys=True).encode()).hexdigest()
    return digest,len(songs)


def publish_status(db):
    digest,count=catalog_digest(db)
    row=db.execute("SELECT published_revision,published_at,published_count,push_version FROM media_publish_state WHERE id=1").fetchone()
    if not row:
        return {"current_count":count,"current_revision":digest,"published_count":0,"published_revision":"","published_at":"","push_version":0,"has_unpublished_changes":count>0}
    return {
        "current_count":count,
        "current_revision":digest,
        "published_count":row["published_count"],
        "published_revision":row["published_revision"],
        "published_at":row["published_at"],
        "push_version":row["push_version"],
        "has_unpublished_changes":row["published_revision"]!=digest,
    }


def push_all_databases(db):
    from media_studio_sync import set_sharing
    set_sharing(db,True)
    digest,count=catalog_digest(db)
    row=db.execute("SELECT push_version FROM media_publish_state WHERE id=1").fetchone()
    next_version=(row["push_version"] if row else 0)+1
    stamp=now()
    db.execute(
        "INSERT INTO media_publish_state(id,published_revision,published_at,published_count,push_version) VALUES (1,?,?,?,?) "
        "ON CONFLICT(id) DO UPDATE SET published_revision=excluded.published_revision,published_at=excluded.published_at,published_count=excluded.published_count,push_version=excluded.push_version",
        (digest,stamp,count,next_version),
    )
    return publish_status(db)


def _song_content_signature(song):
    return canonical(fields(song))


def auto_queue_submission(account_id,username,song_id,value,path=None):
    cleaned=fields(value)
    payload=canonical(cleaned)
    digest=hashlib.sha256(payload.encode()).hexdigest()
    with connect(path) as db:
        db.execute("BEGIN IMMEDIATE")
        # 1. Skip if identical to an existing song in Master DB (by song_id or by normalized title + language).
        if isinstance(song_id,str) and song_id:
            existing=get(db,song_id)
            if existing:
                try:
                    if _song_content_signature(existing)==payload:
                        return {"state":"identical","queued":False,"submission_id":None}
                except ValueError:
                    pass
        tkey=library.normalized(cleaned["title"])
        for row in db.execute("SELECT payload FROM media_songs WHERE title_key=? AND language=?",(tkey,cleaned["language"])).fetchall():
            try:
                if _song_content_signature(json.loads(row["payload"]))==payload:
                    return {"state":"identical","queued":False,"submission_id":None}
            except ValueError:
                pass
        # 2. Skip if this account already submitted this exact payload before (any state).
        dup=db.execute("SELECT id,state FROM media_submissions WHERE account_id=? AND payload_hash=? LIMIT 1",(account_id,digest)).fetchone()
        if dup:
            return {"state":dup["state"],"queued":False,"submission_id":dup["id"]}
        # 3. Respect pending submission cap gracefully.
        if db.execute("SELECT count(*) FROM media_submissions WHERE account_id=? AND state='pending'",(account_id,)).fetchone()[0]>=100:
            return {"state":"limit","queued":False,"submission_id":None}
        req_id="auto_"+hashlib.sha256((str(song_id or "")+"|"+digest).encode()).hexdigest()[:32]
        sid=str(uuid.uuid4())
        db.execute("INSERT INTO media_submissions(id,account_id,username,request_id,payload,payload_hash,created) VALUES (?,?,?,?,?,?,?)",
                   (sid,account_id,username,req_id,payload,digest,now()))
        return {"state":"pending","queued":True,"submission_id":sid}


def review(db,sid,decision,target="",expected="",note=""):
    row=db.execute("SELECT * FROM media_submissions WHERE id=?",(sid,)).fetchone()
    if not row or row["state"]!="pending":
        raise ValueError("This submission has already been reviewed.")
    value=json.loads(row["payload"])
    if decision=="reject":
        result=None
    elif decision=="approve":
        result=save(db,value,action="approve submission")["songId"]
    elif decision=="replace":
        if not target:
            raise ValueError("Choose an existing song to replace.")
        result=save(db,value,target,expected,"replace from submission")["songId"]
    else:
        raise ValueError("Unknown review decision.")
    db.execute("UPDATE media_submissions SET state=?,reviewed=?,result_song_id=?,note=? WHERE id=?",
               ({"reject":"rejected","approve":"approved","replace":"merged"}[decision],now(),result,note[:500],sid))
    return result


def review_bulk(db,sids,decision="approve",note=""):
    if decision not in ("approve","reject"):
        raise ValueError("Unsupported bulk review decision.")
    if not isinstance(sids,list) or not sids:
        raise ValueError("Select at least one song first.")
    approved,skipped=0,0
    seen=set()
    for sid in sids[:100]:
        if not isinstance(sid,str) or not sid or sid in seen:
            continue
        seen.add(sid)
        row=db.execute("SELECT state FROM media_submissions WHERE id=?",(sid,)).fetchone()
        if not row or row["state"]!="pending":
            skipped+=1
            continue
        review(db,sid,decision,note=note)
        approved+=1
    return approved,skipped


def export_master_package(db):
    groups={lang:[] for lang in library.LANGUAGES}
    rows=db.execute("SELECT language,payload FROM media_songs ORDER BY language,title_key,song_id").fetchall()
    for row in rows:
        lang=row["language"]
        if lang in groups:
            groups[lang].append(json.loads(row["payload"]))
    stamp=datetime.now(timezone.utc).strftime("%Y%m%d-%H%M%S")
    master_name=f"master_lyrics_{stamp}.json"
    manifest_name=f"manifest_{stamp}.json"
    master_raw=json.dumps({"schemaVersion":1,"exportedAt":now(),"songsByLanguage":groups},ensure_ascii=False,separators=(",",":")).encode("utf-8")
    counts={lang:len(groups[lang]) for lang in library.LANGUAGES}
    total=sum(counts.values())
    manifest_obj={
        "manifestVersion":1,
        "lyricsSchemaVersion":1,
        "release":f"backup-{stamp}",
        "files":{
            master_name:{
                "sizeBytes":len(master_raw),
                "sha256":hashlib.sha256(master_raw).hexdigest(),
                "songCount":total,
                "languages":counts,
            }
        },
    }
    manifest_raw=json.dumps(manifest_obj,ensure_ascii=False,indent=2).encode("utf-8")
    return {"stamp":stamp,"song_count":total,"counts":counts,"master_name":master_name,"master_raw":master_raw,"manifest_name":manifest_name,"manifest_raw":manifest_raw}


def _upload_drive_json(session_http,folder_id,filename,data):
    boundary="iowo_backup_"+secrets.token_hex(12)
    metadata=json.dumps({"name":filename,"parents":[folder_id],"mimeType":"application/json"})
    body=(
        "--"+boundary+"\r\nContent-Type: application/json; charset=UTF-8\r\n\r\n"+metadata+
        "\r\n--"+boundary+"\r\nContent-Type: application/json; charset=UTF-8\r\n\r\n"
    ).encode("utf-8")+data+("\r\n--"+boundary+"--\r\n").encode("utf-8")
    resp=session_http.post(
        "https://www.googleapis.com/upload/drive/v3/files",
        params={"uploadType":"multipart","fields":"id,name,webViewLink","supportsAllDrives":"true"},
        headers={"Content-Type":"multipart/related; boundary="+boundary},
        data=body,
        timeout=60,
    )
    if resp.status_code>=400:
        detail=resp.text[:240]
        raise ValueError(f"Google Drive upload failed (HTTP {resp.status_code}). Ensure the service account has Editor access to folder {folder_id}. {detail}")
    return resp.json()


def backup_lyrics_to_drive(path=None,folder_id=None):
    target_folder=(folder_id or DRIVE_BACKUP_FOLDER_ID).strip()
    if not re.fullmatch(r"[A-Za-z0-9_-]{10,120}",target_folder):
        raise ValueError("Invalid Google Drive backup folder ID.")
    with connect(path) as db:
        pkg=export_master_package(db)
    from google.auth.transport.requests import AuthorizedSession
    from runtime_config import google_credentials
    creds=google_credentials("service_account.json",scopes=["https://www.googleapis.com/auth/drive"])
    with AuthorizedSession(creds) as http:
        master_res=_upload_drive_json(http,target_folder,pkg["master_name"],pkg["master_raw"])
        manifest_res=_upload_drive_json(http,target_folder,pkg["manifest_name"],pkg["manifest_raw"])
    return {
        "song_count":pkg["song_count"],
        "counts":pkg["counts"],
        "folder_id":target_folder,
        "master_file":master_res.get("name",pkg["master_name"]),
        "manifest_file":manifest_res.get("name",pkg["manifest_name"]),
    }


def section_text(song):
    return "\n\n".join("["+s["id"]+"|"+s["type"]+"|"+s["label"]+"]\n"+"\n".join(s["lyrics"]) for s in song.get("sections",[]))


def parse_form(form):
    sections=[]
    for line in form.get("sections","").splitlines():
        match=HEADER.fullmatch(line.strip())
        if match:
            if sections:
                while sections[-1]["lyrics"] and sections[-1]["lyrics"][-1]=="":
                    sections[-1]["lyrics"].pop()
            sections.append({"id":match[1],"type":match[2],"label":match[3],"lyrics":[]})
        elif sections:
            sections[-1]["lyrics"].append(line)
        elif line.strip():
            raise ValueError("Start each section with a header such as [V1|verse|Verse 1].")
    if sections:
        while sections[-1]["lyrics"] and sections[-1]["lyrics"][-1]=="":
            sections[-1]["lyrics"].pop()
    return fields({"title":form.get("title",""),"artist":form.get("artist",""),"language":form.get("language",""),
                   "sections":sections,"arrangement":re.split(r"[\s,]+",form.get("arrangement","").strip())})


def register_admin(app,guard,session):
    bp=Blueprint("media_studio_admin",__name__,url_prefix="/ao-tool/media-studio/library")

    @bp.before_request
    def protect():
        guard(write=request.method=="POST")
        if request.method=="POST" and (request.content_length is None or request.content_length>512*1024):
            abort(413)

    @bp.after_request
    def private(response):
        response.headers["Cache-Control"]="private, no-store"
        response.headers["X-Robots-Tag"]="noindex, nofollow"
        return response

    def render(**kwargs):
        import secrets
        if not session.get("website_activity_csrf"):
            session["website_activity_csrf"]=secrets.token_urlsafe(32)
        return render_template("media_studio_library.html",csrf=session["website_activity_csrf"],languages=library.LANGUAGES,**kwargs)

    @bp.get("/")
    def index():
        q=request.args.get("q","")[:200]
        lang=request.args.get("language","")[:30]
        artist=request.args.get("artist","")[:300]
        page=max(1,min(100000,request.args.get("page",1,type=int) or 1))
        clauses,params=[],[]
        if q.strip():
            key=library.normalized(q)
            clauses.append("(instr(title_key,?)>0 OR instr(artist_key,?)>0 OR instr(lower(lyric_text),lower(?))>0)")
            params.extend([key or q,key or q,q])
        if lang in library.LANGUAGES:
            clauses.append("language=?");params.append(lang)
        if artist:
            clauses.append("artist_key=?");params.append(artist)
        where=" WHERE "+" AND ".join(clauses) if clauses else ""
        try:
            with connect() as db:
                total=db.execute("SELECT count(*) FROM media_songs"+where,params).fetchone()[0]
                songs=db.execute("SELECT song_id,title,artist,language FROM media_songs"+where+" ORDER BY title_key,song_id LIMIT 50 OFFSET ?",[*params,(page-1)*50]).fetchall()
                artists=db.execute("SELECT artist_key,min(artist) AS artist FROM media_songs GROUP BY artist_key ORDER BY artist_key").fetchall()
                pending=db.execute("SELECT id,username,created,payload FROM media_submissions WHERE state='pending' ORDER BY created LIMIT 100").fetchall()
                queue=[]
                for r in pending:
                    p=json.loads(r["payload"])
                    tkey=library.normalized(p["title"])
                    match_row=db.execute("SELECT song_id,title FROM media_songs WHERE title_key=? AND language=? LIMIT 1",(tkey,p["language"])).fetchone()
                    if not match_row:
                        match_row=db.execute("SELECT song_id,title FROM media_songs WHERE title_key=? LIMIT 1",(tkey,)).fetchone()
                    queue.append(dict(
                        id=r["id"],
                        username=r["username"],
                        created=r["created"],
                        title=p["title"],
                        artist=p.get("artist",""),
                        language=p.get("language",""),
                        has_existing=bool(match_row),
                        existing_title=match_row["title"] if match_row else "",
                    ))
                count=db.execute("SELECT count(*) FROM media_submissions WHERE state='pending'").fetchone()[0]
                from media_studio_sync import sharing_enabled
                sharing=sharing_enabled(db)
                pub=publish_status(db)
            return render(view="index",songs=songs,artists=artists,queue=queue,pending_count=count,sharing=sharing,pub=pub,q=q,language=lang,artist=artist,total=total,page=page)
        except ValueError as e:
            return render(view="index",error=str(e),songs=[],artists=[],queue=[],pending_count=0,pub=None,q=q,language=lang,artist=artist,total=0,page=1)

    @bp.post("/push")
    def push_all():
        try:
            with connect() as db:
                db.execute("BEGIN IMMEDIATE")
                pub=push_all_databases(db)
            flash(f"Pushed {pub['published_count']} songs (Update #{pub['push_version']}) to all church databases. Connected IOWO Media Studio apps will automatically download new songs on startup.","success")
        except ValueError as exc:
            flash(str(exc),"error")
        return redirect(url_for("media_studio_admin.index"))

    @bp.post("/backup-drive")
    def backup_drive():
        try:
            result=backup_lyrics_to_drive()
            flash(f"Backed up {result['song_count']} songs to Google Drive ({result['master_file']} & {result['manifest_file']}).","success")
        except Exception as exc:
            flash(f"Google Drive backup failed: {exc}","error")
        return redirect(url_for("media_studio_admin.index"))

    @bp.post("/review-bulk")
    def review_bulk_action():
        sids=request.form.getlist("sid")
        decision=request.form.get("decision","approve")
        try:
            with connect() as db:
                db.execute("BEGIN IMMEDIATE")
                done_count,skipped=review_bulk(db,sids,decision=decision)
            verb="Approved" if decision=="approve" else "Rejected"
            msg=f"{verb} {done_count} selected song(s)."
            if decision=="approve" and done_count>0:
                msg+=" Click 'Push New Songs to All Databases' to publish them to all churches."
            if skipped:
                msg+=f" ({skipped} already reviewed.)"
            flash(msg,"success")
        except ValueError as exc:
            flash(str(exc),"error")
        return redirect(url_for("media_studio_admin.index"))

    @bp.post("/sharing")
    def sharing():
        from media_studio_sync import set_sharing
        value=request.form.get("enabled")
        if value not in ("0","1"):
            abort(400)
        try:
            with connect() as db:
                db.execute("BEGIN IMMEDIATE")
                set_sharing(db,value=="1")
            flash("Master Lyrics sharing enabled." if value=="1" else "Master Lyrics sharing paused.","success")
        except ValueError as exc:
            flash(str(exc),"error")
        return redirect(url_for("media_studio_admin.index"))

    @bp.get("/song")
    def editor():
        sid=request.args.get("id","")[:100]
        with connect() as db:
            song=get(db,sid) if sid else {"title":"","artist":"","language":"Cebuano","sections":[],"arrangement":[]}
        if song is None:
            abort(404)
        return render(view="edit",song=song,sid=sid,rev=revision(song) if sid else "",sections=section_text(song),arrangement=", ".join(song["arrangement"]))

    @bp.post("/song")
    def edit():
        sid=request.form.get("id","")[:100]
        expected=request.form.get("revision","")
        try:
            value=parse_form(request.form)
            with connect() as db:
                db.execute("BEGIN IMMEDIATE")
                song=save(db,value,sid,expected,"edit" if sid else "add")
            flash("Song saved to private Master Lyrics.","success")
            return redirect(url_for("media_studio_admin.editor",id=song["songId"]))
        except ValueError as e:
            value={k:request.form.get(k,"") for k in ("title","artist","language")}
            return render(view="edit",error=str(e),song=value,sid=sid,rev=expected,sections=request.form.get("sections",""),arrangement=request.form.get("arrangement","")),400

    @bp.post("/song/delete")
    def delete_action():
        sid=request.form.get("id","")[:100]
        try:
            with connect() as db:
                db.execute("BEGIN IMMEDIATE")
                removed=delete_song(db,sid)
            flash(f"Removed '{removed.get('title','')}' from Master Lyrics. Click 'Push New Songs to All Databases' to update connected churches.","success")
        except ValueError as exc:
            flash(str(exc),"error")
        return redirect(url_for("media_studio_admin.index",
                                q=request.form.get("q","")[:200],
                                language=request.form.get("language","")[:30],
                                artist=request.form.get("artist","")[:300],
                                page=request.form.get("page",1)))

    @bp.get("/review/<sid>")
    def review_page(sid):
        with connect() as db:
            row=db.execute("SELECT * FROM media_submissions WHERE id=?",(sid,)).fetchone()
            if not row:
                abort(404)
            value=json.loads(row["payload"])
        text="\n".join(line for s in value["sections"] for line in s["lyrics"])
        candidates=library.find_duplicates(value["title"],text,value["language"])
        target=request.args.get("target","")[:100]
        if not target and candidates:
            target=candidates[0]["song_id"]
        with connect() as db:
            existing=get(db,target) if target else None
        return render(view="review",submission=row,song=value,candidates=candidates,existing=existing,rev=revision(existing) if existing else "",target=target,sections=section_text(value),existing_sections=section_text(existing) if existing else "")

    @bp.post("/review/<sid>")
    def review_action(sid):
        try:
            decision=request.form.get("decision","")
            with connect() as db:
                db.execute("BEGIN IMMEDIATE")
                review(db,sid,decision,request.form.get("target",""),request.form.get("revision",""),request.form.get("note",""))
            flash("Submission reviewed. Approved songs follow the global sharing setting.","success")
            return redirect(url_for("media_studio_admin.index"))
        except ValueError as e:
            flash(str(e),"error")
            return redirect(url_for("media_studio_admin.review_page",sid=sid))

    app.register_blueprint(bp)
