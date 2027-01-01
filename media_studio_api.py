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

from flask import Blueprint, g, jsonify, request, render_template, session, make_response, redirect, url_for, abort
import base64
import calendar
from datetime import datetime, timezone
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import rsa, padding
from runtime_config import data_path

PREFIX = "/api/v1/media-studio"
ID = re.compile(r"[A-Za-z0-9_-]{1,80}")
TOKEN = re.compile(r"[A-Za-z0-9_-]{43}")
LANGUAGES = ("Cebuano", "English", "Tagalog")
DIAG_MAX_REPORTS = 1000


def _diag_db_path(app_or_path=None):
    if app_or_path is None:
        return Path(data_path("media_studio_accounts.db")).resolve()
    if isinstance(app_or_path, (str, Path)):
        return Path(app_or_path).resolve()
    return Path(app_or_path.config.get("MEDIA_STUDIO_AUTH_DATABASE") or data_path("media_studio_accounts.db")).resolve()


def _ensure_diag_table(db):
    db.execute("""
        CREATE TABLE IF NOT EXISTS voice_diagnostics (
            id TEXT PRIMARY KEY,
            kind TEXT NOT NULL CHECK(kind IN ('song','sermon')),
            app_version TEXT NOT NULL DEFAULT '',
            device_name TEXT NOT NULL DEFAULT '',
            language TEXT NOT NULL DEFAULT '',
            engine TEXT NOT NULL DEFAULT '',
            model TEXT NOT NULL DEFAULT '',
            source_label TEXT NOT NULL DEFAULT '',
            setlist_name TEXT NOT NULL DEFAULT '',
            songs_json TEXT NOT NULL DEFAULT '[]',
            chunks INTEGER NOT NULL DEFAULT 0,
            auto_adv INTEGER NOT NULL DEFAULT 0,
            jumps INTEGER NOT NULL DEFAULT 0,
            matched INTEGER NOT NULL DEFAULT 0,
            dropped INTEGER NOT NULL DEFAULT 0,
            errors INTEGER NOT NULL DEFAULT 0,
            avg_ms INTEGER NOT NULL DEFAULT 0,
            entries_count INTEGER NOT NULL DEFAULT 0,
            report_text TEXT NOT NULL DEFAULT '',
            payload_json TEXT NOT NULL,
            created INTEGER NOT NULL
        )
    """)
    db.execute("CREATE INDEX IF NOT EXISTS voice_diagnostics_created ON voice_diagnostics(created DESC)")


def _safe_int(val, default=0, low=0, high=10000000):
    try:
        n = int(val)
    except (TypeError, ValueError):
        return default
    return max(low, min(high, n))


def _safe_str(val, max_len=200):
    if not isinstance(val, str):
        return ""
    return val.strip()[:max_len]


def diagnostics_list(app_or_path=None, kind="", limit=100):
    path = _diag_db_path(app_or_path)
    if not path.is_file():
        return {"total": 0, "song": 0, "sermon": 0, "avg_ms": 0}, []
    with closing(sqlite3.connect(path, timeout=10)) as db:
        db.row_factory = sqlite3.Row
        _ensure_diag_table(db)
        stat_row = db.execute(
            "SELECT count(*) AS total, "
            "COALESCE(sum(CASE WHEN kind='song' THEN 1 ELSE 0 END), 0) AS song, "
            "COALESCE(sum(CASE WHEN kind='sermon' THEN 1 ELSE 0 END), 0) AS sermon, "
            "COALESCE(ROUND(AVG(NULLIF(avg_ms, 0))), 0) AS avg_ms "
            "FROM voice_diagnostics"
        ).fetchone()
        stats = {
            "total": int(stat_row["total"] or 0),
            "song": int(stat_row["song"] or 0),
            "sermon": int(stat_row["sermon"] or 0),
            "avg_ms": int(stat_row["avg_ms"] or 0),
        }
        where = " WHERE kind=?" if kind in ("song", "sermon") else ""
        params = [kind, max(1, min(300, int(limit or 100)))] if where else [max(1, min(300, int(limit or 100)))]
        rows = db.execute(
            "SELECT id,kind,app_version,device_name,language,engine,model,source_label,setlist_name,"
            "chunks,auto_adv,jumps,matched,dropped,errors,avg_ms,entries_count,created "
            "FROM voice_diagnostics" + where + " ORDER BY created DESC LIMIT ?",
            params,
        ).fetchall()
        items = []
        for r in rows:
            item = dict(r)
            item["created_label"] = datetime.fromtimestamp(r["created"], timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
            items.append(item)
        return stats, items


def diagnostic_get(diag_id, app_or_path=None):
    if not isinstance(diag_id, str) or not ID.fullmatch(diag_id):
        return None
    path = _diag_db_path(app_or_path)
    if not path.is_file():
        return None
    with closing(sqlite3.connect(path, timeout=10)) as db:
        db.row_factory = sqlite3.Row
        _ensure_diag_table(db)
        row = db.execute("SELECT * FROM voice_diagnostics WHERE id=?", (diag_id,)).fetchone()
        if not row:
            return None
        item = dict(row)
        item["created_label"] = datetime.fromtimestamp(row["created"], timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
        try:
            item["songs"] = json.loads(row["songs_json"] or "[]")
        except ValueError:
            item["songs"] = []
        try:
            item["payload"] = json.loads(row["payload_json"] or "{}")
        except ValueError:
            item["payload"] = {}
        return item


def diagnostic_delete(diag_id, app_or_path=None):
    if not isinstance(diag_id, str) or not ID.fullmatch(diag_id):
        return False
    path = _diag_db_path(app_or_path)
    if not path.is_file():
        return False
    with closing(sqlite3.connect(path, timeout=10)) as db:
        _ensure_diag_table(db)
        with db:
            cur = db.execute("DELETE FROM voice_diagnostics WHERE id=?", (diag_id,))
            return cur.rowcount > 0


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
                CREATE TABLE IF NOT EXISTS external_accounts (
                    account_key TEXT PRIMARY KEY, church_name TEXT NOT NULL, created INTEGER NOT NULL,
                    amount_paid REAL NOT NULL DEFAULT 0);
                CREATE TABLE IF NOT EXISTS activation_codes (
                    code_id TEXT PRIMARY KEY, code_hash TEXT UNIQUE NOT NULL, account_key TEXT NOT NULL,
                    months INTEGER NOT NULL CHECK(months IN (1,12)), created INTEGER NOT NULL,
                    redeemed INTEGER, device_id TEXT, activation_nonce TEXT, cancelled INTEGER NOT NULL DEFAULT 0,
                    amount_paid REAL NOT NULL DEFAULT 0);
                CREATE TABLE IF NOT EXISTS external_licenses (
                    device_id TEXT PRIMARY KEY, account_key TEXT NOT NULL, expires INTEGER NOT NULL,
                    binding TEXT NOT NULL);
                CREATE TABLE IF NOT EXISTS license_signing (
                    id INTEGER PRIMARY KEY CHECK(id=1), private_key BLOB NOT NULL);
                CREATE TABLE IF NOT EXISTS license_audit (
                    id INTEGER PRIMARY KEY AUTOINCREMENT, action TEXT NOT NULL, subject TEXT NOT NULL, created INTEGER NOT NULL);
                CREATE TABLE IF NOT EXISTS workspace_records (
                    account_key TEXT NOT NULL, category TEXT NOT NULL, record_id TEXT NOT NULL,
                    version INTEGER NOT NULL, updated INTEGER NOT NULL, payload TEXT NOT NULL,
                    mutation_id TEXT NOT NULL, deleted INTEGER NOT NULL DEFAULT 0,
                    PRIMARY KEY(account_key,category,record_id));
                CREATE TABLE IF NOT EXISTS attempts (
                    key TEXT PRIMARY KEY, bucket INTEGER NOT NULL, count INTEGER NOT NULL);
                CREATE TABLE IF NOT EXISTS setlists (
                    account_key TEXT NOT NULL, setlist_id TEXT NOT NULL, version INTEGER NOT NULL,
                    deleted INTEGER NOT NULL DEFAULT 0, updated INTEGER NOT NULL, payload TEXT NOT NULL,
                    mutation_id TEXT NOT NULL, mutation_hash TEXT NOT NULL,
                    PRIMARY KEY(account_key,setlist_id));
                CREATE TABLE IF NOT EXISTS voice_diagnostics (
                    id TEXT PRIMARY KEY,
                    kind TEXT NOT NULL CHECK(kind IN ('song','sermon')),
                    app_version TEXT NOT NULL DEFAULT '',
                    device_name TEXT NOT NULL DEFAULT '',
                    language TEXT NOT NULL DEFAULT '',
                    engine TEXT NOT NULL DEFAULT '',
                    model TEXT NOT NULL DEFAULT '',
                    source_label TEXT NOT NULL DEFAULT '',
                    setlist_name TEXT NOT NULL DEFAULT '',
                    songs_json TEXT NOT NULL DEFAULT '[]',
                    chunks INTEGER NOT NULL DEFAULT 0,
                    auto_adv INTEGER NOT NULL DEFAULT 0,
                    jumps INTEGER NOT NULL DEFAULT 0,
                    matched INTEGER NOT NULL DEFAULT 0,
                    dropped INTEGER NOT NULL DEFAULT 0,
                    errors INTEGER NOT NULL DEFAULT 0,
                    avg_ms INTEGER NOT NULL DEFAULT 0,
                    entries_count INTEGER NOT NULL DEFAULT 0,
                    report_text TEXT NOT NULL DEFAULT '',
                    payload_json TEXT NOT NULL,
                    created INTEGER NOT NULL);
                CREATE INDEX IF NOT EXISTS voice_diagnostics_created ON voice_diagnostics(created DESC);
            """)
            if "amount_paid" not in {r[1] for r in db.execute("PRAGMA table_info(external_accounts)").fetchall()}:
                db.execute("ALTER TABLE external_accounts ADD COLUMN amount_paid REAL NOT NULL DEFAULT 0")
            if "amount_paid" not in {r[1] for r in db.execute("PRAGMA table_info(activation_codes)").fetchall()}:
                db.execute("ALTER TABLE activation_codes ADD COLUMN amount_paid REAL NOT NULL DEFAULT 0")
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
        result = {k: profile[k] for k in ("account_id", "username", "church_id", "area", "name")}
        result["kind"] = profile.get("kind", "iowo")
        result["support_exempt"] = result["kind"] == "external" or result["username"].casefold() == "pijeme"
        return result

    def external_profile(row):
        return {"account_id": row["account_key"], "username": row["account_key"],
                "church_id": row["account_key"], "area": "", "name": row["church_name"],
                "kind": "external", "credential_tag": "external-v1"}

    def add_months(stamp, months):
        start = datetime.fromtimestamp(stamp, timezone.utc)
        year, month = divmod(start.year * 12 + start.month - 1 + months, 12)
        month += 1
        return int(start.replace(year=year, month=month,
                   day=min(start.day, calendar.monthrange(year, month)[1])).timestamp())

    def b64(value):
        return base64.b64encode(value).decode("ascii")

    def sign_license(db, account_key, device_id, binding, expires, issued):
        row = db.execute("SELECT private_key FROM license_signing WHERE id=1").fetchone()
        if row:
            private = serialization.load_der_private_key(row["private_key"], password=None)
        else:
            private = rsa.generate_private_key(public_exponent=65537, key_size=3072)
            encoded = private.private_bytes(serialization.Encoding.DER,
                serialization.PrivateFormat.PKCS8, serialization.NoEncryption())
            db.execute("INSERT INTO license_signing VALUES (1,?)", (encoded,))
        public = private.public_key().public_numbers()
        payload = json.dumps({"v":1,"kind":"external","account_id":account_key,"device_id":device_id,
            "binding":binding,"expires":expires,"issued":issued},sort_keys=True,separators=(",",":")).encode()
        signature = private.sign(payload,padding.PKCS1v15(),hashes.SHA256())
        return {"payload":b64(payload),"signature":b64(signature),
            "modulus":b64(public.n.to_bytes((public.n.bit_length()+7)//8,"big")),
            "exponent":b64(public.e.to_bytes((public.e.bit_length()+7)//8,"big"))}

    def audit(db, action, subject):
        db.execute("INSERT INTO license_audit(action,subject,created) VALUES(?,?,?)",
                   (action,subject,int(time.time())))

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
        if request.endpoint in ("media_studio_api.activate", "media_studio_api.activate_code", "media_studio_api.submit_diagnostics"):
            return None
        header = request.headers.get("Authorization", "")
        token = header[7:] if header.startswith("Bearer ") else ""
        if not TOKEN.fullmatch(token):
            return error("Device activation required.", 401)
        with database() as db:
            row = db.execute("SELECT * FROM devices WHERE token_hash=? AND revoked=0",
                             (hash_text(token),)).fetchone()
            device = dict(row) if row else None
        profile = None
        if device:
            if device["credential_tag"] == "external-v1":
                with database() as db:
                    external = db.execute("SELECT a.* FROM external_accounts a JOIN external_licenses l ON l.account_key=a.account_key WHERE l.device_id=? AND l.expires>?",
                                          (device["device_id"],int(time.time()))).fetchone()
                    if external:
                        profile = external_profile(external)
            else:
                profile = account(device["username"])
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
            if count >= 2:
                return error("Two-computer limit reached. Contact the administrator to release an unused device.", 409)
            db.execute("INSERT INTO devices VALUES (?,?,?,?,?,?,?,?,0)",
                       (device_id, hash_text(token), profile["account_id"], profile["username"],
                        profile["credential_tag"], device_name, now, now))
            audit(db,"iowo-activated",device_id)
        return jsonify(ok=True, token=token, device_id=device_id, profile=profile_public(profile))

    @api.post("/activate-code")
    def activate_code():
        body=request.get_json()
        code, name, binding, nonce=(body.get(k,"") for k in ("code","device_name","binding","nonce"))
        if not all(isinstance(v,str) for v in (code,name,binding,nonce)):
            return error("Invalid activation fields.",400)
        code=code.strip().upper().replace("-","")
        name=name.strip()
        if not re.fullmatch(r"IOWO[A-F0-9]{40}",code) or not name or len(name)>100 or not re.fullmatch(r"[a-f0-9]{64}",binding) or not re.fullmatch(r"[a-f0-9]{32}",nonce):
            return error("Enter a valid activation code.",400)
        digest=hash_text(code)
        if not rate_limit("code:"+digest):
            return error("Too many attempts. Try again later.",429)
        now=int(time.time())
        with database() as db:
            db.execute("BEGIN IMMEDIATE")
            row=db.execute("SELECT * FROM activation_codes WHERE code_hash=? AND cancelled=0",(digest,)).fetchone()
            if not row:
                return error("Invalid or cancelled activation code.",401)
            account_key=row["account_key"]
            external=db.execute("SELECT * FROM external_accounts WHERE account_key=?",(account_key,)).fetchone()
            if not external:
                return error("External account unavailable.",409)
            # A lost response can be retried only with the original random nonce and device binding.
            token=base64.urlsafe_b64encode(hmac.new(secret(),("studio-code-v1:"+digest+":"+nonce+":"+binding).encode(),hashlib.sha256).digest()).decode().rstrip("=")
            if row["redeemed"] is not None:
                device=db.execute("SELECT d.*,l.expires,l.binding FROM devices d JOIN external_licenses l ON l.device_id=d.device_id WHERE d.device_id=?",(row["device_id"],)).fetchone()
                if not device or device["revoked"] or device["expires"]<=now or row["activation_nonce"]!=nonce or device["binding"]!=binding or not hmac.compare_digest(device["token_hash"],hash_text(token)):
                    return error("This activation code has already been used.",409)
                device_id,expires,issued=device["device_id"],device["expires"],device["created"]
            else:
                device_id=secrets.token_hex(16)
                old=db.execute("SELECT MAX(l.expires) FROM external_licenses l JOIN devices d ON d.device_id=l.device_id WHERE l.account_key=? AND d.revoked=0 AND l.binding=?",(account_key,binding)).fetchone()[0]
                expires=add_months(max(now,old or 0),row["months"])
                issued=now
                # One external workspace has one current online device. Renewal preserves its account ID.
                db.execute("UPDATE devices SET revoked=1 WHERE account_key=?",(account_key,))
                db.execute("INSERT INTO devices VALUES(?,?,?,?,?,?,?,?,0)",(device_id,hash_text(token),account_key,account_key,"external-v1",name,now,now))
                db.execute("INSERT INTO external_licenses VALUES(?,?,?,?)",(device_id,account_key,expires,binding))
                db.execute("UPDATE activation_codes SET redeemed=?,device_id=?,activation_nonce=? WHERE code_id=?",(now,device_id,nonce,row["code_id"]))
                audit(db,"external-activated",device_id)
            license_data=sign_license(db,account_key,device_id,binding,expires,issued)
        return jsonify(ok=True,token=token,device_id=device_id,profile=profile_public(external_profile(external)),license=license_data)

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

    # Portable metadata only. Never accept media files, local paths or credentials.
    PORTABLE = {
        "scenes", "lyrics_presets", "verse_lists", "scripture_presets",
        "scripture_settings", "settings", "personal_songs", "announcements", "audio_mixes"
    }
    PORTABLE_SETTINGS = {
        "style-facebook", "style-led", "quickTransition", "standby-screen",
        "mediaFavorites", "defaultCameraFrameStyle", "instantCameraSwitch",
        "shortcut-bank", "startupWorkspace"
    }
    def portable_category(category, rid):
        return (category in PORTABLE and isinstance(rid, str) and 0 < len(rid) <= 180
                and all(ord(ch) >= 32 for ch in rid)
                and (category != "settings" or rid in PORTABLE_SETTINGS)
                and (category != "scripture_settings" or rid in ("defaultPreset-facebook","defaultPreset-led")))
    def portable_value(value, depth=0):
        if depth > 24:
            return False
        if isinstance(value, dict):
            if len(value)>2000:
                return False
            for k,v in value.items():
                if k.lower() in {"token","password","secret","credential","credentials","sourcepath","filepath","url","mediasnapshot","cameraid","broadcastoutput","monitoroutput","mediaoutput","device","deviceid"}:
                    return False
                if not portable_value(v,depth+1):
                    return False
            return True
        if isinstance(value, list):
            return len(value)<=5000 and all(portable_value(v,depth+1) for v in value)
        if isinstance(value,str):
            return len(value)<=100000 and not value.lower().startswith(("data:","file:","blob:"))
        return value is None or isinstance(value,(bool,int,float))
    def workspace_view(row):
        return {"category":row["category"],"id":row["record_id"],"version":row["version"],
                "updated":row["updated"],"deleted":bool(row["deleted"]),
                "value":None if row["deleted"] else json.loads(row["payload"])}
    @api.post("/workspace/list")
    def workspace_list():
        body=request.get_json()
        category,after=body.get("category",""),body.get("after","")
        if not isinstance(category,str) or category not in PORTABLE or not isinstance(after,str) or len(after)>180:
            return error("Invalid workspace category or cursor.",400)
        with database() as db:
            rows=db.execute("SELECT * FROM workspace_records WHERE account_key=? AND category=? AND record_id>? ORDER BY record_id LIMIT 11",
                (g.studio_profile["account_id"],category,after)).fetchall()
        return jsonify(ok=True,records=[workspace_view(row) for row in rows[:10]],
                       next_cursor=rows[9]["record_id"] if len(rows)>10 else None)
    @api.post("/workspace/save")
    def workspace_save():
        body=request.get_json()
        category,rid=body.get("category"),body.get("id")
        version,mutation,deleted=body.get("base_version"),body.get("mutation_id"),body.get("deleted",False)
        if not isinstance(category,str) or not portable_category(category,rid) or type(version) is not int or not 0<=version<2147483647 or not isinstance(mutation,str) or not ID.fullmatch(mutation) or type(deleted) is not bool:
            return error("Invalid workspace record.",400)
        value=None if deleted else body.get("value")
        if not portable_value(value):
            return error("Workspace record contains unsupported or local-only data.",400)
        try:
            encoded=json.dumps(value,ensure_ascii=False,sort_keys=True,separators=(",",":"),allow_nan=False)
        except (ValueError,TypeError):
            return error("Invalid workspace data.",400)
        size=len(encoded.encode("utf-8"))
        if size>200000:
            return error("Workspace record exceeds 200 KB.",413)
        key=g.studio_profile["account_id"]
        with database() as db:
            db.execute("BEGIN IMMEDIATE")
            if not db.execute("SELECT 1 FROM devices WHERE device_id=? AND revoked=0",(g.studio_device["device_id"],)).fetchone():
                return error("Device deactivated.",401)
            row=db.execute("SELECT * FROM workspace_records WHERE account_key=? AND category=? AND record_id=?",(key,category,rid)).fetchone()
            if row and row["mutation_id"]==mutation:
                if row["payload"]!=encoded or bool(row["deleted"])!=deleted:
                    return error("Mutation ID already used.",409)
                return jsonify(ok=True,record=workspace_view(row))
            if version!=(row["version"] if row else 0):
                return jsonify(ok=False,error="Workspace record changed on another computer.",current=workspace_view(row) if row else None),409
            count,total=db.execute("SELECT count(*),COALESCE(sum(length(CAST(payload AS BLOB))),0) FROM workspace_records WHERE account_key=?",(key,)).fetchone()
            if (not row and count>=5000) or total-(len(row["payload"].encode("utf-8")) if row else 0)+size>25*1024*1024:
                return error("Private workspace storage limit reached.",409)
            db.execute("INSERT OR REPLACE INTO workspace_records VALUES(?,?,?,?,?,?,?,?)",(key,category,rid,version+1,int(time.time()),encoded,mutation,int(deleted)))
            row=db.execute("SELECT * FROM workspace_records WHERE account_key=? AND category=? AND record_id=?",(key,category,rid)).fetchone()
        return jsonify(ok=True,record=workspace_view(row))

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

    @api.post("/lyrics/auto-upload")
    def auto_upload_songs():
        import media_studio_admin as admin
        body=request.get_json()
        items=body.get("songs")
        if not isinstance(items,list) or not 1<=len(items)<=40:
            return error("Provide between 1 and 40 songs.",400)
        key=g.studio_profile["account_id"]
        username=g.studio_profile["username"]
        saved_personal,queued_review,skipped_identical=0,0,0
        saved_ids=[]
        errors=[]
        now_ts=int(time.time())
        validated=[]
        for idx,item in enumerate(items):
            if not isinstance(item,dict):
                errors.append(f"Item {idx}: invalid object")
                continue
            sid=item.get("song_id")
            raw_song=item.get("song")
            if not isinstance(sid,str) or not 1<=len(sid)<=180 or not isinstance(raw_song,dict):
                errors.append(f"Item {idx}: missing song_id or song")
                continue
            try:
                cleaned=admin.fields(raw_song)
            except ValueError as exc:
                errors.append(f"{sid}: {exc}")
                continue
            # Preserve songId/id on the personal copy so desktop sync can restore it seamlessly.
            personal_copy=dict(cleaned)
            personal_copy["songId"]=sid
            personal_copy["id"]=sid
            try:
                encoded=json.dumps(personal_copy,ensure_ascii=False,sort_keys=True,separators=(",",":"),allow_nan=False)
            except (ValueError,TypeError):
                errors.append(f"{sid}: invalid JSON")
                continue
            if len(encoded.encode("utf-8"))>200000:
                errors.append(f"{sid}: exceeds 200 KB")
                continue
            validated.append((sid,cleaned,encoded))
        # Step 1: Save each uploaded song to the user's personal cloud database first.
        with database() as db:
            db.execute("BEGIN IMMEDIATE")
            if not db.execute("SELECT 1 FROM devices WHERE device_id=? AND revoked=0",(g.studio_device["device_id"],)).fetchone():
                return error("Device deactivated.",401)
            for sid,cleaned,encoded in validated:
                size=len(encoded.encode("utf-8"))
                row=db.execute("SELECT version,payload,deleted FROM workspace_records WHERE account_key=? AND category='personal_songs' AND record_id=?",(key,sid)).fetchone()
                if row and not row["deleted"] and row["payload"]==encoded:
                    saved_personal+=1
                    saved_ids.append(sid)
                    continue
                count,total=db.execute("SELECT count(*),COALESCE(sum(length(CAST(payload AS BLOB))),0) FROM workspace_records WHERE account_key=?",(key,)).fetchone()
                if (not row and count>=5000) or total-(len(row["payload"].encode("utf-8")) if row else 0)+size>25*1024*1024:
                    errors.append(f"{sid}: personal storage limit reached")
                    continue
                next_ver=(row["version"] if row else 0)+1
                mutation="auto_"+hashlib.sha256((sid+"|"+encoded).encode("utf-8")).hexdigest()[:32]
                db.execute("INSERT OR REPLACE INTO workspace_records VALUES(?,?,?,?,?,?,?,0)",(key,"personal_songs",sid,next_ver,now_ts,encoded,mutation))
                saved_personal+=1
                saved_ids.append(sid)
        # Step 2: Queue genuinely new/changed songs for owner side-by-side review before merging to Master DB.
        for sid,cleaned,_encoded in validated:
            try:
                qres=admin.auto_queue_submission(key,username,sid,cleaned)
                if qres.get("queued"):
                    queued_review+=1
                elif qres.get("state")=="identical":
                    skipped_identical+=1
            except ValueError:
                # Master Lyrics DB may not be initialized yet; personal DB save already succeeded.
                pass
        return jsonify(ok=True,saved_personal=saved_personal,saved_ids=saved_ids,queued_review=queued_review,skipped_identical=skipped_identical,errors=errors)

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

    @api.route("/diagnostics", methods=["GET", "POST"])
    def submit_diagnostics():
        # Opt-in voice diagnostics upload (Song Lyrics & Sermon Auto Verse).
        # No raw audio, passwords, or activation keys are accepted or stored.
        ip_bucket = int(time.time()) // 600
        ip_key = hash_text("diag_ip:" + str(request.remote_addr or ""))
        with database() as db:
            db.execute("BEGIN IMMEDIATE")
            db.execute("DELETE FROM attempts WHERE bucket < ?", (ip_bucket - 1,))
            row = db.execute("SELECT bucket,count FROM attempts WHERE key=?", (ip_key,)).fetchone()
            if row and row["bucket"] == ip_bucket and row["count"] >= 30:
                return error("Too many diagnostic uploads. Try again later.", 429)
            db.execute(
                "INSERT INTO attempts VALUES (?,?,1) ON CONFLICT(key) DO UPDATE SET "
                "count=CASE WHEN bucket=excluded.bucket THEN count+1 ELSE 1 END,bucket=excluded.bucket",
                (ip_key, ip_bucket),
            )
        body = request.get_json()
        kind = _safe_str(body.get("kind"), 20).lower()
        if kind not in ("song", "sermon"):
            return error("Diagnostic kind must be 'song' or 'sermon'.", 400)
        stats_in = body.get("stats") if isinstance(body.get("stats"), dict) else {}
        entries_in = body.get("entries") if isinstance(body.get("entries"), list) else []
        songs_in = body.get("songs") if isinstance(body.get("songs"), list) else []
        clean_entries = []
        for entry in entries_in[:400]:
            if not isinstance(entry, dict):
                continue
            item = {
                "t": _safe_str(entry.get("t"), 40),
                "song": _safe_str(entry.get("song"), 180),
                "heard": _safe_str(entry.get("heard"), 500),
                "action": _safe_str(entry.get("action"), 240),
                "dur": round(float(entry.get("dur") or 0), 2) if isinstance(entry.get("dur"), (int, float)) else 0,
                "ms": _safe_int(entry.get("ms"), 0, 0, 120000),
            }
            if entry.get("ref"):
                item["ref"] = _safe_str(entry.get("ref"), 120)
            clean_entries.append(item)
        clean_songs = []
        for s in songs_in[:40]:
            if not isinstance(s, dict):
                continue
            title = _safe_str(s.get("title"), 200)
            if not title:
                continue
            song_obj = {
                "title": title,
                "language": _safe_str(s.get("language"), 40),
                "artist": _safe_str(s.get("artist"), 140),
            }
            secs = s.get("sections")
            if isinstance(secs, list):
                clean_secs = []
                for sec in secs[:40]:
                    if isinstance(sec, dict):
                        lines = sec.get("lyrics") if isinstance(sec.get("lyrics"), list) else []
                        clean_secs.append({
                            "label": _safe_str(sec.get("label"), 80),
                            "lyrics": [_safe_str(ln, 240) for ln in lines[:40] if isinstance(ln, str)],
                        })
                if clean_secs:
                    song_obj["sections"] = clean_secs
            clean_songs.append(song_obj)
        chunks = _safe_int(stats_in.get("chunks"), len(clean_entries), 0, 1000000)
        auto_adv = _safe_int(stats_in.get("auto_adv", stats_in.get("advanced")), 0, 0, 1000000)
        jumps = _safe_int(stats_in.get("jumps", stats_in.get("navs")), 0, 0, 1000000)
        matched = _safe_int(stats_in.get("matched"), 0, 0, 1000000)
        dropped = _safe_int(stats_in.get("dropped"), 0, 0, 1000000)
        errors = _safe_int(stats_in.get("errors"), 0, 0, 1000000)
        avg_ms = _safe_int(stats_in.get("avg_ms", stats_in.get("avgMs")), 0, 0, 120000)
        report_text = body.get("report_text") if isinstance(body.get("report_text"), str) else ""
        if len(report_text) > 200000:
            report_text = report_text[:200000]
        client_id = _safe_str(body.get("client_id"), 64)
        diag_id = "diag_" + (client_id if (client_id and ID.fullmatch(client_id)) else secrets.token_hex(12))
        now_ts = int(time.time())
        clean_payload = {
            "id": diag_id,
            "kind": kind,
            "app_version": _safe_str(body.get("app_version"), 40),
            "device_name": _safe_str(body.get("device_name"), 100),
            "language": _safe_str(body.get("language"), 40),
            "engine": _safe_str(body.get("engine"), 40),
            "model": _safe_str(body.get("model"), 120),
            "source_label": _safe_str(body.get("source_label"), 180),
            "setlist_name": _safe_str(body.get("setlist_name"), 180),
            "songs": clean_songs,
            "stats": {
                "chunks": chunks,
                "auto_adv": auto_adv,
                "jumps": jumps,
                "matched": matched,
                "dropped": dropped,
                "errors": errors,
                "avg_ms": avg_ms,
            },
            "entries": clean_entries,
            "report_text": report_text,
            "created": now_ts,
        }
        payload_json = json.dumps(clean_payload, ensure_ascii=False, separators=(",", ":"))
        songs_json = json.dumps(clean_songs, ensure_ascii=False, separators=(",", ":"))
        if len(payload_json.encode("utf-8")) > 480 * 1024:
            return error("Diagnostic report exceeds 480 KB.", 413)
        with database() as db:
            db.execute("BEGIN IMMEDIATE")
            db.execute(
                "INSERT OR IGNORE INTO voice_diagnostics "
                "(id,kind,app_version,device_name,language,engine,model,source_label,setlist_name,"
                "songs_json,chunks,auto_adv,jumps,matched,dropped,errors,avg_ms,entries_count,"
                "report_text,payload_json,created) "
                "VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (
                    diag_id, kind, clean_payload["app_version"], clean_payload["device_name"],
                    clean_payload["language"], clean_payload["engine"], clean_payload["model"],
                    clean_payload["source_label"], clean_payload["setlist_name"], songs_json,
                    chunks, auto_adv, jumps, matched, dropped, errors, avg_ms,
                    len(clean_entries), report_text, payload_json, now_ts,
                ),
            )
            # Keep newest DIAG_MAX_REPORTS entries to bound SQLite size.
            db.execute(
                "DELETE FROM voice_diagnostics WHERE id NOT IN "
                "(SELECT id FROM voice_diagnostics ORDER BY created DESC LIMIT ?)",
                (DIAG_MAX_REPORTS,),
            )
        return jsonify(ok=True, id=diag_id)

    @api.post("/updates/latest")
    def latest_update():
        import media_studio_maintenance as maintenance
        try:
            release=maintenance.latest_release()
        except (OSError,ValueError):
            return error("Release metadata unavailable.",503)
        return jsonify(ok=True,release=release)

    def parse_amount(raw):
        text = str(raw or "").strip().replace(",", "")
        if not text:
            return 0.0
        val = round(float(text), 2)
        if val < 0 or val > 10000000:
            raise ValueError("Invalid amount paid.")
        return val

    # Owner-only web administration. Existing website owner and CSRF guards are reused.
    def license_admin():
        owner._require_website_owner(write=request.method=="POST")
        if not session.get("website_activity_csrf"):
            session["website_activity_csrf"]=secrets.token_urlsafe(32)
        generated=None
        with database() as db:
            if request.method=="POST":
                db.execute("BEGIN IMMEDIATE")
                action=request.form.get("action")
                subject=request.form.get("subject","")
                if action=="generate":
                    months=request.form.get("months")
                    if months not in ("1","12"):
                        abort(400)
                    try:
                        amount=parse_amount(request.form.get("amount_paid","0"))
                    except ValueError:
                        abort(400)
                    if subject:
                        if not db.execute("SELECT 1 FROM external_accounts WHERE account_key=?",(subject,)).fetchone():
                            abort(404)
                        account_key=subject
                        db.execute("UPDATE external_accounts SET amount_paid=COALESCE(amount_paid,0)+? WHERE account_key=?",(amount,account_key))
                    else:
                        name=request.form.get("church","").strip()
                        if not name or len(name)>150:
                            abort(400)
                        account_key="ext_"+secrets.token_hex(16)
                        db.execute("INSERT INTO external_accounts(account_key,church_name,created,amount_paid) VALUES(?,?,?,?)",(account_key,name,int(time.time()),amount))
                    raw=secrets.token_hex(20).upper()
                    generated="IOWO-"+"-".join(raw[i:i+5] for i in range(0,len(raw),5))
                    code_id=secrets.token_hex(16)
                    db.execute("INSERT INTO activation_codes(code_id,code_hash,account_key,months,created,amount_paid) VALUES(?,?,?,?,?,?)",
                               (code_id,hash_text("IOWO"+raw),account_key,int(months),int(time.time()),amount))
                    audit(db,"code-created",f"{code_id} (paid {amount:.2f})")
                elif action=="update_amount":
                    try:
                        amount=parse_amount(request.form.get("amount_paid","0"))
                    except ValueError:
                        abort(400)
                    db.execute("UPDATE external_accounts SET amount_paid=? WHERE account_key=?",(amount,subject))
                    audit(db,"amount-updated",f"{subject[:40]} -> {amount:.2f}")
                elif action=="cancel":
                    db.execute("UPDATE activation_codes SET cancelled=1 WHERE code_id=? AND redeemed IS NULL",(subject,))
                    audit(db,"code-cancelled",subject[:80])
                elif action=="revoke":
                    db.execute("UPDATE devices SET revoked=1 WHERE device_id=?",(subject,))
                    audit(db,"device-revoked",subject[:80])
                elif action=="delete_device":
                    db.execute("DELETE FROM external_licenses WHERE device_id=?",(subject,))
                    db.execute("DELETE FROM devices WHERE device_id=?",(subject,))
                    audit(db,"device-deleted",subject[:80])
                elif action=="delete_account":
                    row=db.execute("SELECT church_name FROM external_accounts WHERE account_key=?",(subject,)).fetchone()
                    db.execute("DELETE FROM external_licenses WHERE account_key=?",(subject,))
                    db.execute("DELETE FROM devices WHERE account_key=?",(subject,))
                    db.execute("DELETE FROM activation_codes WHERE account_key=?",(subject,))
                    db.execute("DELETE FROM workspace_records WHERE account_key=?",(subject,))
                    db.execute("DELETE FROM setlists WHERE account_key=?",(subject,))
                    db.execute("DELETE FROM external_accounts WHERE account_key=?",(subject,))
                    audit(db,"account-deleted",(row["church_name"] if row else subject)[:80])
                else:
                    abort(400)
            devices=db.execute("SELECT d.device_id,d.username,d.device_name,d.created,d.last_used,d.revoked,d.account_key,a.church_name,l.expires FROM devices d LEFT JOIN external_licenses l ON d.device_id=l.device_id LEFT JOIN external_accounts a ON a.account_key=d.account_key ORDER BY d.created DESC").fetchall()
            accounts=db.execute("SELECT a.*, (SELECT count(*) FROM devices d WHERE d.account_key=a.account_key AND d.revoked=0) AS active_devices FROM external_accounts a ORDER BY a.church_name").fetchall()
            codes=db.execute("SELECT c.code_id,c.months,c.created,c.redeemed,c.cancelled,c.amount_paid,a.church_name FROM activation_codes c JOIN external_accounts a ON a.account_key=c.account_key ORDER BY c.created DESC LIMIT 500").fetchall()
            history=db.execute("SELECT action,subject,created FROM license_audit ORDER BY id DESC LIMIT 100").fetchall()
            storage=db.execute("SELECT account_key,count(*) AS records,COALESCE(sum(length(CAST(payload AS BLOB))),0) AS bytes FROM workspace_records WHERE deleted=0 GROUP BY account_key ORDER BY bytes DESC").fetchall()
        total_paid=sum(float(a["amount_paid"] or 0) for a in accounts)
        if request.method=="POST" and generated is None:
            return redirect(url_for("media_studio_licenses"))
        response=make_response(render_template("media_studio_licenses.html",devices=devices,accounts=accounts,codes=codes,history=history,
            generated=generated,storage=storage,total_paid=total_paid,csrf=session["website_activity_csrf"],now=int(time.time()),
            datefmt=lambda value: datetime.fromtimestamp(value,timezone.utc).strftime("%Y-%m-%d %H:%M UTC") if value else "—"))
        response.headers["Cache-Control"]="private, no-store"
        response.headers["X-Robots-Tag"]="noindex, nofollow"
        return response

    app.add_url_rule("/ao-tool/media-studio/licenses","media_studio_licenses",license_admin,methods=["GET","POST"])
    app.register_blueprint(api)

