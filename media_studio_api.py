"""Private Media Studio device activation and versioned setlists."""
from contextlib import closing, contextmanager
import hashlib
import hmac
import json
import re
import secrets
import sqlite3
import time
from pathlib import Path

from flask import Blueprint, g, jsonify, request
from runtime_config import data_path

PREFIX = "/api/v1/media-studio"
ID = re.compile(r"[A-Za-z0-9_-]{1,80}")
TOKEN = re.compile(r"[A-Za-z0-9_-]{43}")
LANGUAGES = ("Cebuano", "English", "Tagalog")


def register_media_studio_routes(app, owner):
    api = Blueprint("media_studio_api", __name__, url_prefix=PREFIX)

    def error(message, code):
        return jsonify(ok=False, error=message), code

    def hash_text(value):
        return hashlib.sha256(value.encode()).hexdigest()

    def secret():
        key = app.secret_key
        if not key or key == "change-this-secret-key-123":
            return None
        return key.encode() if isinstance(key, str) else key

    @contextmanager
    def database():
        path = Path(app.config.get("MEDIA_STUDIO_AUTH_DATABASE") or data_path("media_studio_accounts.db")).resolve()
        if Path(app.static_folder).resolve() in path.parents:
            raise RuntimeError("Media Studio storage must be private")
        path.parent.mkdir(parents=True, exist_ok=True)
        with closing(sqlite3.connect(path, timeout=10)) as db:
            db.row_factory = sqlite3.Row
            db.execute("PRAGMA busy_timeout=10000")
            db.executescript("""
                CREATE TABLE IF NOT EXISTS devices (
                    device_id TEXT PRIMARY KEY, token_hash TEXT UNIQUE NOT NULL,
                    account_key TEXT NOT NULL, username TEXT NOT NULL, credential_tag TEXT NOT NULL,
                    device_name TEXT NOT NULL, created INTEGER NOT NULL, last_used INTEGER NOT NULL,
                    revoked INTEGER NOT NULL DEFAULT 0);
                CREATE INDEX IF NOT EXISTS devices_account ON devices(account_key,revoked);
                CREATE TABLE IF NOT EXISTS attempts (
                    key TEXT PRIMARY KEY, bucket INTEGER NOT NULL, count INTEGER NOT NULL);
                CREATE TABLE IF NOT EXISTS setlists (
                    account_key TEXT NOT NULL, setlist_id TEXT NOT NULL, version INTEGER NOT NULL,
                    deleted INTEGER NOT NULL DEFAULT 0, updated INTEGER NOT NULL, payload TEXT NOT NULL,
                    mutation_id TEXT NOT NULL, mutation_hash TEXT NOT NULL,
                    PRIMARY KEY(account_key,setlist_id));
            """)
            with db:
                yield db

    def account(username):
        rows = owner.get_db().execute(
            "SELECT username,password,name,position,sex,age FROM sheet_accounts_cache "
            "WHERE LOWER(TRIM(username))=LOWER(?) LIMIT 2", (username.strip(),)).fetchall()
        if len(rows) != 1:
            return None
        row = dict(rows[0])
        role = str(row.get("position") or "").strip().casefold()
        if role not in ("pastor", "area overseer", "ao"):
            return None
        username = str(row["username"]).strip().lower()
        area = str(row.get("age") or "").strip()
        church_id = str(row.get("sex") or "").strip() if role == "pastor" else "area:" + area if area else ""
        password = str(row.get("password") or "").strip()
        if not church_id or not password:
            return None
        key = hash_text(json.dumps([username, church_id], ensure_ascii=False))
        tag = hmac.new(secret(), ("media-studio-v1\0" + key + "\0" + password).encode(), hashlib.sha256).hexdigest()
        return {"account_id": key, "username": username, "church_id": church_id,
                "area": area, "name": str(row.get("name") or username),
                "password": password, "credential_tag": tag}

    def profile_public(profile):
        return {k: profile[k] for k in ("account_id", "username", "church_id", "area", "name")}

    def rate_limit(username):
        # Fixed windows shared across workers; never trust a client-supplied forwarded IP.
        bucket = int(time.time()) // 600
        keys = [(hash_text("user:" + username.lower()), 10),
                (hash_text("ip:" + str(request.remote_addr or "")), 120)]
        with database() as db:
            db.execute("BEGIN IMMEDIATE")
            db.execute("DELETE FROM attempts WHERE bucket < ?", (bucket - 1,))
            for key, maximum in keys:
                row = db.execute("SELECT bucket,count FROM attempts WHERE key=?", (key,)).fetchone()
                if row and row["bucket"] == bucket and row["count"] >= maximum:
                    return False
            for key, maximum in keys:
                db.execute("INSERT INTO attempts VALUES (?,?,1) ON CONFLICT(key) DO UPDATE SET "
                           "count=CASE WHEN bucket=excluded.bucket THEN count+1 ELSE 1 END,bucket=excluded.bucket",
                           (key, bucket))
        return True

    @api.before_request
    def authenticate():
        if not secret():
            return error("Media Studio authentication is not configured.", 503)
        if request.method != "POST" or request.mimetype != "application/json":
            return error("Use a JSON POST request.", 415)
        if request.content_length is None or request.content_length > 512 * 1024:
            return error("Request exceeds the allowed size.", 413)
        if not isinstance(request.get_json(silent=True), dict):
            return error("A JSON object is required.", 400)
        if request.endpoint == "media_studio_api.activate":
            return None
        header = request.headers.get("Authorization", "")
        token = header[7:] if header.startswith("Bearer ") else ""
        if not TOKEN.fullmatch(token):
            return error("Device activation required.", 401)
        with database() as db:
            row = db.execute("SELECT * FROM devices WHERE token_hash=? AND revoked=0",
                             (hash_text(token),)).fetchone()
            device = dict(row) if row else None
        profile = account(device["username"]) if device else None
        if not profile or profile["account_id"] != device["account_key"] or not hmac.compare_digest(
                profile["credential_tag"], device["credential_tag"]):
            return error("Activate this device again.", 401)
        g.studio_profile, g.studio_device = profile, device
        with database() as db:
            # Limit last-seen writes during frequent sync checks.
            db.execute("UPDATE devices SET last_used=? WHERE device_id=? AND last_used<?",
                       (int(time.time()), device["device_id"], int(time.time())-60))

    @api.after_request
    def private(response):
        response.headers["Cache-Control"] = "private, no-store"
        response.headers["X-Content-Type-Options"] = "nosniff"
        response.headers["X-Robots-Tag"] = "noindex, nofollow"
        return response

    @api.post("/activate")
    def activate():
        body = request.get_json()
        username, password, device_name = (body.get(k, "") for k in ("username", "password", "device_name"))
        if not all(isinstance(v, str) for v in (username, password, device_name)):
            return error("Invalid activation fields.", 400)
        username, password, device_name = username.strip(), password.strip(), device_name.strip()
        if not username or not password or not device_name or len(username)>200 or len(password)>500 or len(device_name)>100:
            return error("Enter username, password and laptop name.", 400)
        if not rate_limit(username):
            return error("Too many activation attempts. Try again later.", 429)
        if owner.sync_from_sheets_if_needed() is False:
            return error("Account service temporarily unavailable.", 503)
        profile = account(username)
        if not profile or not hmac.compare_digest(profile["password"].encode(), password.encode()):
            return error("Invalid church account or password.", 401)
        token, device_id = secrets.token_urlsafe(32), secrets.token_hex(16)
        now = int(time.time())
        with database() as db:
            db.execute("BEGIN IMMEDIATE")
            # Bound resources while allowing multiple installations per account.
            count = db.execute("SELECT count(*) FROM devices WHERE account_key=? AND revoked=0 AND credential_tag=?",
                               (profile["account_id"], profile["credential_tag"])).fetchone()[0]
            if count >= 30:
                return error("Device limit reached. Deactivate an unused laptop first.", 409)
            db.execute("INSERT INTO devices VALUES (?,?,?,?,?,?,?,?,0)",
                       (device_id, hash_text(token), profile["account_id"], profile["username"],
                        profile["credential_tag"], device_name, now, now))
        return jsonify(ok=True, token=token, device_id=device_id, profile=profile_public(profile))

    @api.post("/status")
    def status():
        import media_studio_lyrics
        import media_studio_sync
        library = media_studio_lyrics.database_status()
        sharing = media_studio_sync.status()
        return jsonify(ok=True, profile=profile_public(g.studio_profile),
                       device_id=g.studio_device["device_id"],
                       library={"release": library["release"], "languages": list(LANGUAGES),
                                **sharing})

    @api.post("/devices")
    def devices():
        with database() as db:
            rows = db.execute("SELECT device_id,device_name,created,last_used FROM devices "
                              "WHERE account_key=? AND revoked=0 AND credential_tag=? ORDER BY created DESC",
                              (g.studio_profile["account_id"], g.studio_profile["credential_tag"])).fetchall()
        return jsonify(ok=True, devices=[dict(row) for row in rows], current_device_id=g.studio_device["device_id"])

    @api.post("/deactivate")
    def deactivate():
        device_id = request.get_json().get("device_id", g.studio_device["device_id"])
        if not isinstance(device_id, str) or not ID.fullmatch(device_id):
            return error("Invalid device ID.", 400)
        with database() as db:
            db.execute("UPDATE devices SET revoked=1 WHERE account_key=? AND device_id=?",
                       (g.studio_profile["account_id"], device_id))
        return jsonify(ok=True)

    def setlist_view(row):
        return {"id": row["setlist_id"], "version": row["version"], "deleted": bool(row["deleted"]),
                "updated": row["updated"], "setlist": None if row["deleted"] else json.loads(row["payload"])}

    @api.post("/setlists/list")
    def list_setlists():
        body = request.get_json()
        after = body.get("after", "")
        if not isinstance(after, str) or (after and not ID.fullmatch(after)):
            return error("Invalid cursor.", 400)
        with database() as db:
            rows = db.execute("SELECT * FROM setlists WHERE account_key=? AND setlist_id>? ORDER BY setlist_id LIMIT 51",
                              (g.studio_profile["account_id"], after)).fetchall()
        return jsonify(ok=True, setlists=[setlist_view(row) for row in rows[:50]],
                       next_cursor=rows[49]["setlist_id"] if len(rows)>50 else None)

    @api.post("/setlists/save")
    def save_setlist():
        body = request.get_json()
        sid, mutation = body.get("id"), body.get("mutation_id")
        version, deleted = body.get("base_version"), body.get("deleted", False)
        if (not isinstance(sid, str) or not ID.fullmatch(sid) or not isinstance(mutation, str) or
                not ID.fullmatch(mutation) or type(version) is not int or version<0 or type(deleted) is not bool):
            return error("Invalid setlist ID, mutation ID or version.", 400)
        payload = body.get("setlist")
        if deleted:
            payload = {}
        else:
            if not isinstance(payload, dict) or set(payload)-{"name", "items", "service_date"}:
                return error("Invalid setlist.", 400)
            name, items, date = payload.get("name"), payload.get("items"), payload.get("service_date", "")
            if (not isinstance(name, str) or not name.strip() or len(name)>200 or not isinstance(items, list)
                    or len(items)>500 or not isinstance(date, str) or (date and not re.fullmatch(r"\d{4}-\d{2}-\d{2}", date))
                    or not all(isinstance(item, str) and 0<len(item)<=200 for item in items)):
                return error("Invalid setlist name, date or song IDs.", 400)
            payload = {"name": name.strip(), "items": items, "service_date": date}
        encoded = json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
        mutation_hash = hash_text(json.dumps([version, deleted, encoded]))
        key = g.studio_profile["account_id"]
        with database() as db:
            db.execute("BEGIN IMMEDIATE")
            # Check revocation again inside the same write transaction.
            if not db.execute("SELECT 1 FROM devices WHERE device_id=? AND revoked=0",
                              (g.studio_device["device_id"],)).fetchone():
                return error("Device deactivated.", 401)
            row = db.execute("SELECT * FROM setlists WHERE account_key=? AND setlist_id=?", (key, sid)).fetchone()
            if row and row["mutation_id"] == mutation:
                if row["mutation_hash"] != mutation_hash:
                    return error("Mutation ID already used for different content.", 409)
                return jsonify(ok=True, setlist=setlist_view(row))
            if version != (row["version"] if row else 0):
                return jsonify(ok=False, error="Setlist changed on another laptop.",
                               current=setlist_view(row) if row else None), 409
            if not row and db.execute("SELECT count(*) FROM setlists WHERE account_key=?", (key,)).fetchone()[0]>=2000:
                return error("Setlist storage limit reached.", 409)
            db.execute("INSERT OR REPLACE INTO setlists VALUES (?,?,?,?,?,?,?,?)",
                       (key, sid, version+1, int(deleted), int(time.time()), encoded, mutation, mutation_hash))
            row = db.execute("SELECT * FROM setlists WHERE account_key=? AND setlist_id=?", (key, sid)).fetchone()
        return jsonify(ok=True, setlist=setlist_view(row))

    @api.post("/lyrics/submit")
    def submit_song():
        import media_studio_admin as admin
        body=request.get_json()
        try:
            result=admin.submit(g.studio_profile["account_id"],g.studio_profile["username"],
                                body.get("request_id"),body.get("song"))
            return jsonify(ok=True,**result)
        except ValueError as exc:
            return error(str(exc),400)

    @api.post("/lyrics/submission-status")
    def submission_status():
        import media_studio_admin as admin
        sid=request.get_json().get("submission_id")
        if not isinstance(sid,str) or not ID.fullmatch(sid):
            return error("Invalid submission ID.",400)
        try:
            result=admin.submission_status(g.studio_profile["account_id"],sid)
        except ValueError as exc:
            return error(str(exc),503)
        return jsonify(ok=True,submission=result) if result else error("Submission not found.",404)

    def lyrics_response(operation):
        import media_studio_sync as sync
        try:
            return jsonify(ok=True,**operation(sync))
        except sync.SharingDisabled as exc:
            return error(str(exc),403)
        except sync.CatalogChanged as exc:
            return error(str(exc),409)
        except (sync.CatalogUnavailable,sqlite3.Error):
            return error("Master Lyrics temporarily unavailable.",503)
        except ValueError as exc:
            return error(str(exc),400)

    @api.post("/lyrics/manifest")
    def lyrics_manifest():
        body=request.get_json()
        return lyrics_response(lambda sync:sync.manifest(body.get("languages")))

    @api.post("/lyrics/download")
    def download():
        body=request.get_json()
        return lyrics_response(lambda sync:sync.download(body.get("languages"),body.get("songs")))

    @api.post("/updates/latest")
    def latest_update():
        import media_studio_maintenance as maintenance
        try:
            release=maintenance.latest_release()
        except (OSError,ValueError):
            return error("Release metadata unavailable.",503)
        return jsonify(ok=True,release=release)

    app.register_blueprint(api)

