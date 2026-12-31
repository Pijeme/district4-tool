"""MixHub activation, isolated from Media Studio licenses and device slots."""
import base64
from contextlib import closing, contextmanager
import hashlib
import hmac
import json
from pathlib import Path
import re
import secrets
import sqlite3
import time
from urllib.parse import urlparse

from flask import Blueprint, abort, g, jsonify, make_response, render_template, request, session
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import padding, rsa
from runtime_config import data_path


def register_mixhub_routes(app, owner):
    api = Blueprint("mixhub_api", __name__, url_prefix="/api/v1/mixhub")

    @contextmanager
    def database():
        path = Path(app.config.get("MIXHUB_DATABASE") or data_path("mixhub_accounts.db")).resolve()
        if app.static_folder and (path == Path(app.static_folder).resolve() or Path(app.static_folder).resolve() in path.parents):
            raise RuntimeError("MixHub storage must be private")
        path.parent.mkdir(parents=True, exist_ok=True)
        with closing(sqlite3.connect(str(path), timeout=10)) as db:
            db.row_factory = sqlite3.Row
            db.executescript("""
                CREATE TABLE IF NOT EXISTS licenses (
                    id TEXT PRIMARY KEY, kind TEXT NOT NULL, name TEXT NOT NULL,
                    username TEXT NOT NULL DEFAULT '', code_hash TEXT UNIQUE,
                    amount_paid REAL NOT NULL DEFAULT 0,
                    cancelled INTEGER NOT NULL DEFAULT 0, created INTEGER NOT NULL);
                CREATE TABLE IF NOT EXISTS devices (
                    id TEXT PRIMARY KEY, license_id TEXT NOT NULL, binding TEXT NOT NULL,
                    name TEXT NOT NULL, token_hash TEXT NOT NULL UNIQUE, credential_tag TEXT NOT NULL, nonce TEXT NOT NULL,
                    created INTEGER NOT NULL, last_used INTEGER NOT NULL, revoked INTEGER NOT NULL DEFAULT 0,
                    UNIQUE(license_id,binding));
                CREATE INDEX IF NOT EXISTS mixhub_devices_license ON devices(license_id,revoked);
                CREATE TABLE IF NOT EXISTS signing (id INTEGER PRIMARY KEY CHECK(id=1), private_key BLOB NOT NULL);
                CREATE TABLE IF NOT EXISTS attempts (key TEXT PRIMARY KEY, bucket INTEGER NOT NULL, count INTEGER NOT NULL);
                CREATE TABLE IF NOT EXISTS settings (key TEXT PRIMARY KEY, value TEXT NOT NULL);
                CREATE TABLE IF NOT EXISTS audit (id INTEGER PRIMARY KEY AUTOINCREMENT, action TEXT NOT NULL, subject TEXT NOT NULL, created INTEGER NOT NULL);
            """)
            cols = {r[1] for r in db.execute("PRAGMA table_info(licenses)").fetchall()}
            if "amount_paid" not in cols:
                db.execute("ALTER TABLE licenses ADD COLUMN amount_paid REAL NOT NULL DEFAULT 0")
            with db:
                yield db

    def digest(value):
        return hashlib.sha256(value.encode()).hexdigest()

    def secret():
        value = app.secret_key
        if not value or value == "change-this-secret-key-123":
            return None
        return value.encode() if isinstance(value, str) else value

    def error(message, status):
        return jsonify(ok=False, error=message), status

    def field(body, name, maximum=200):
        value = body.get(name, "")
        if not isinstance(value, str) or not value.strip() or len(value) > maximum:
            raise ValueError("Enter valid activation details.")
        return value.strip()

    def account(username):
        # Every unique IOWO identity is eligible; role/church fields are not access filters.
        rows = owner.get_db().execute(
            "SELECT username,password,name FROM sheet_accounts_cache WHERE LOWER(TRIM(username))=LOWER(?) LIMIT 2",
            (username.strip(),)).fetchall()
        if len(rows) != 1:
            return None
        row = dict(rows[0])
        password = str(row.get("password") or "").strip()
        if not password:
            return None
        username = str(row["username"]).strip().casefold()
        tag = hmac.new(secret(), ("mixhub-v1\0" + username + "\0" + password).encode(), hashlib.sha256).hexdigest()
        return {"username": username, "name": str(row.get("name") or username), "password": password, "tag": tag,
                "id": "iowo_" + digest(username)}

    def audit(db, action, subject):
        db.execute("INSERT INTO audit(action,subject,created) VALUES(?,?,?)", (action, subject, int(time.time())))

    def limited(identity):
        bucket = int(time.time()) // 600
        keys = [(digest("identity:" + identity.casefold()), 10), (digest("ip:" + (request.remote_addr or "")), 120)]
        with database() as db:
            db.execute("BEGIN IMMEDIATE")
            db.execute("DELETE FROM attempts WHERE bucket<?", (bucket - 1,))
            for key, maximum in keys:
                row = db.execute("SELECT bucket,count FROM attempts WHERE key=?", (key,)).fetchone()
                if row and row["bucket"] == bucket and row["count"] >= maximum:
                    return True
            for key, _ in keys:
                db.execute("INSERT INTO attempts VALUES(?,?,1) ON CONFLICT(key) DO UPDATE SET count=CASE WHEN bucket=excluded.bucket THEN count+1 ELSE 1 END,bucket=excluded.bucket", (key, bucket))
        return False

    def signed(db, license_row, device):
        row = db.execute("SELECT private_key FROM signing WHERE id=1").fetchone()
        if row:
            key = serialization.load_der_private_key(row[0], password=None)
        else:
            key = rsa.generate_private_key(public_exponent=65537, key_size=3072)
            db.execute("INSERT INTO signing VALUES(1,?)", (key.private_bytes(serialization.Encoding.DER, serialization.PrivateFormat.PKCS8, serialization.NoEncryption()),))
        payload = json.dumps({"v": 1, "product": "mixhub", "kind": license_row["kind"], "account_id": license_row["id"],
            "device_id": device["id"], "binding": device["binding"], "name": license_row["name"],
            "username": license_row["username"], "device_limit": 2, "lifetime": True, "issued": int(time.time()),
            "support_eligible": license_row["kind"] == "iowo" and license_row["username"].casefold() != "pijeme"},
            sort_keys=True, separators=(",", ":")).encode()
        encode = lambda value: base64.b64encode(value).decode("ascii")
        return {"payload": encode(payload), "signature": encode(key.sign(payload, padding.PKCS1v15(), hashes.SHA256())),
                "public_key": encode(key.public_key().public_bytes(serialization.Encoding.DER, serialization.PublicFormat.SubjectPublicKeyInfo))}

    def snapshot(db, license_row, device):
        devices = [dict(r) for r in db.execute("SELECT id AS device_id,name,created,last_used FROM devices WHERE license_id=? AND revoked=0 ORDER BY created,id", (license_row["id"],))]
        return {"ok": True, "device_id": device["id"], "device_limit": 2, "remaining": max(0, 2-len(devices)), "devices": devices,
                "license": signed(db, license_row, device)}

    @api.before_request
    def authenticate():
        if request.endpoint == "mixhub_api.latest_update":
            return None
        if not secret():
            return error("Activation service is not configured.", 503)
        if request.method != "POST" or request.content_length is None or request.content_length > 8192:
            return error("A small JSON POST is required.", 400)
        body = request.get_json(silent=True)
        if not isinstance(body, dict):
            return error("A JSON object is required.", 400)
        if request.endpoint in ("mixhub_api.activate", "mixhub_api.activate_code"):
            return None
        header = request.headers.get("Authorization", "")
        token = header[7:] if header.startswith("Bearer ") else ""
        if not re.fullmatch(r"[A-Za-z0-9_-]{43}", token):
            return error("Activation required.", 401)
        with database() as db:
            device = db.execute("SELECT * FROM devices WHERE token_hash=? AND revoked=0", (digest(token),)).fetchone()
            license_row = db.execute("SELECT * FROM licenses WHERE id=? AND cancelled=0", (device["license_id"],)).fetchone() if device else None
        if not license_row:
            return error("This device was deactivated. Activate again to continue.", 401)
        if license_row["kind"] == "iowo":
            if owner.sync_from_sheets_if_needed() is False:
                return error("Account service temporarily unavailable.", 503)
            profile = account(license_row["username"])
            if not profile or not hmac.compare_digest(profile["tag"], device["credential_tag"]):
                return error("Sign in again to confirm your IOWO account.", 401)
        if body.get("binding") != device["binding"]:
            return error("Activation belongs to another device.", 401)
        g.mixhub_device, g.mixhub_license = dict(device), dict(license_row)

    @api.after_request
    def private(response):
        response.headers["Cache-Control"] = "private, no-store"
        response.headers["X-Content-Type-Options"] = "nosniff"
        response.headers["X-Robots-Tag"] = "noindex, nofollow"
        return response

    def activate_device(body, profile=None):
        try:
            binding, name = field(body, "binding", 64), field(body, "device_name", 100)
            if not re.fullmatch(r"[a-f0-9]{64}", binding):
                raise ValueError("Invalid device registration.")
        except ValueError as exc:
            return error(str(exc), 400)
        now = int(time.time())
        with database() as db:
            # Serializes seat allocation across processes. Retries on the same binding reuse its slot.
            db.execute("BEGIN IMMEDIATE")
            if profile:
                license_id, tag = profile["id"], profile["tag"]
                db.execute("INSERT INTO licenses(id,kind,name,username,created) VALUES(?,?,?,?,?) ON CONFLICT(id) DO UPDATE SET name=excluded.name",
                    (license_id, "iowo", profile["name"], profile["username"], now))
            else:
                code = body.get("code", "").strip().upper().replace("-", "")
                row = db.execute("SELECT id FROM licenses WHERE code_hash=? AND kind='external' AND cancelled=0", (digest(code),)).fetchone()
                if not row:
                    return error("Invalid or cancelled activation code.", 401)
                license_id, tag = row["id"], "external-v1"
            license_row = db.execute("SELECT * FROM licenses WHERE id=? AND cancelled=0", (license_id,)).fetchone()
            if not license_row:
                return error("This license is unavailable. Contact the developer.", 403)
            old = db.execute("SELECT * FROM devices WHERE license_id=? AND binding=?", (license_id, binding)).fetchone()
            if not old or old["revoked"]:
                count = db.execute("SELECT count(*) FROM devices WHERE license_id=? AND revoked=0", (license_id,)).fetchone()[0]
                if count >= 2:
                    return error("Both device slots are occupied. Deactivate an old device or contact the developer.", 409)
            # Stable credential-dependent token makes an identical lost-response retry recoverable.
            nonce = old["nonce"] if old and not old["revoked"] and old["credential_tag"] == tag else secrets.token_hex(16)
            token = base64.urlsafe_b64encode(hmac.new(secret(), ("mixhub-token-v1\0"+license_id+"\0"+binding+"\0"+tag+"\0"+nonce).encode(), hashlib.sha256).digest()).decode().rstrip("=")
            device_id = old["id"] if old else secrets.token_hex(16)
            db.execute("INSERT INTO devices VALUES(?,?,?,?,?,?,?,?,?,0) ON CONFLICT(license_id,binding) DO UPDATE SET name=excluded.name,token_hash=excluded.token_hash,credential_tag=excluded.credential_tag,nonce=excluded.nonce,last_used=excluded.last_used,revoked=0",
                (device_id, license_id, binding, name, digest(token), tag, nonce, now, now))
            device = db.execute("SELECT * FROM devices WHERE id=?", (device_id,)).fetchone()
            result = snapshot(db, license_row, device)
            result["token"] = token
            audit(db, "activated", device_id)
        return jsonify(result)

    @api.post("/activate")
    def activate():
        body = request.get_json()
        try:
            username, password = field(body, "username"), field(body, "password", 500)
        except ValueError as exc:
            return error(str(exc), 400)
        if limited(username):
            return error("Too many attempts. Try again later.", 429)
        if owner.sync_from_sheets_if_needed() is False:
            return error("Account service temporarily unavailable.", 503)
        profile = account(username)
        if not profile or not hmac.compare_digest(profile["password"].encode(), password.encode()):
            return error("Invalid IOWO username or password.", 401)
        return activate_device(body, profile)

    @api.post("/activate-code")
    def activate_code():
        body = request.get_json()
        try:
            code = field(body, "code", 100).upper().replace("-", "")
        except ValueError as exc:
            return error(str(exc), 400)
        if not re.fullmatch(r"MIXHUB[A-F0-9]{40}", code):
            return error("Enter a valid MixHub activation code.", 400)
        if limited("code:"+digest(code)):
            return error("Too many attempts. Try again later.", 429)
        return activate_device(body)

    @api.post("/status")
    def status():
        with database() as db:
            db.execute("BEGIN IMMEDIATE")
            # Recheck after taking the write lock, including concurrent owner deactivation.
            device = db.execute("SELECT * FROM devices WHERE id=? AND revoked=0", (g.mixhub_device["id"],)).fetchone()
            license_row = db.execute("SELECT * FROM licenses WHERE id=? AND cancelled=0", (g.mixhub_license["id"],)).fetchone()
            if not device or not license_row:
                return error("This device was deactivated.", 401)
            db.execute("UPDATE devices SET last_used=? WHERE id=?", (int(time.time()), device["id"]))
            result = snapshot(db, license_row, device)
        return jsonify(result)

    @api.post("/deactivate")
    def deactivate():
        subject = request.get_json().get("device_id", g.mixhub_device["id"])
        if not isinstance(subject, str) or len(subject) > 80:
            return error("Invalid device.", 400)
        with database() as db:
            db.execute("BEGIN IMMEDIATE")
            actor = db.execute("SELECT 1 FROM devices WHERE id=? AND revoked=0", (g.mixhub_device["id"],)).fetchone()
            if not actor:
                return error("This device was deactivated.", 401)
            changed = db.execute("UPDATE devices SET revoked=1 WHERE id=? AND license_id=? AND revoked=0", (subject, g.mixhub_license["id"])).rowcount
            if not changed:
                return error("Device not found for this license.", 404)
            audit(db, "user-deactivated", subject)
        return jsonify(ok=True, deactivated=subject)

    @api.get("/updates/latest")
    def latest_update():
        with database() as db:
            row = db.execute("SELECT value FROM settings WHERE key='release'").fetchone()
            messenger = db.execute("SELECT value FROM settings WHERE key='messenger'").fetchone()
        return jsonify(ok=True, release=json.loads(row[0]) if row else None, messenger=messenger[0] if messenger else "")

    def valid_release(form):
        version, version_code = form.get("version", "").strip(), form.get("version_code", "")
        url, sha = form.get("url", "").strip(), form.get("sha256", "").strip().lower()
        parsed = urlparse(url)
        if not re.fullmatch(r"\d+\.\d+\.\d+", version) or not version_code.isdigit() or not 1 <= int(version_code) <= 2100000000:
            raise ValueError("Enter a version and positive Android version code.")
        if parsed.scheme != "https" or parsed.netloc != "github.com" or not parsed.path.startswith("/Pijeme/worship-mixhub/releases/download/") or not parsed.path.endswith(".apk") or parsed.query or parsed.fragment:
            raise ValueError("Use an APK in the official MixHub GitHub release repository.")
        if not re.fullmatch(r"[a-f0-9]{64}", sha):
            raise ValueError("Enter the APK SHA-256 checksum.")
        return {"version": version, "version_code": int(version_code), "url": url, "sha256": sha, "notes": form.get("notes", "")[:4000]}

    def parse_amount(raw):
        text = str(raw or "").strip().replace(",", "")
        if not text:
            return 0.0
        try:
            val = round(float(text), 2)
        except ValueError:
            raise ValueError("Enter a valid numeric amount paid.")
        if val < 0 or val > 10000000:
            raise ValueError("Amount paid must be between 0 and 10,000,000.")
        return val

    def admin():
        owner._require_website_owner(write=request.method == "POST")
        if not session.get("website_activity_csrf"):
            session["website_activity_csrf"] = secrets.token_urlsafe(32)
        generated, message = None, ""
        with database() as db:
            if request.method == "POST":
                if request.content_length is None or request.content_length > 16384:
                    abort(413)
                db.execute("BEGIN IMMEDIATE")
                action, subject = request.form.get("action"), request.form.get("subject", "")
                if action == "generate":
                    name = request.form.get("name", "").strip()
                    if not name or len(name) > 150:
                        abort(400)
                    try:
                        amount = parse_amount(request.form.get("amount_paid", "0"))
                    except ValueError as exc:
                        message = str(exc)
                    else:
                        raw = secrets.token_hex(20).upper()
                        generated = "MIXHUB-" + "-".join(raw[i:i+5] for i in range(0, len(raw), 5))
                        license_id = "ext_" + secrets.token_hex(16)
                        db.execute("INSERT INTO licenses(id,kind,name,code_hash,amount_paid,created) VALUES(?,?,?,?,?,?)", (license_id, "external", name, digest("MIXHUB"+raw), amount, int(time.time())))
                        audit(db, "code-created", f"{name} (paid {amount:.2f})"[:120])
                elif action == "update_amount":
                    try:
                        amount = parse_amount(request.form.get("amount_paid", "0"))
                    except ValueError as exc:
                        message = str(exc)
                    else:
                        db.execute("UPDATE licenses SET amount_paid=? WHERE id=?", (amount, subject))
                        audit(db, "amount-updated", f"{subject[:40]} -> {amount:.2f}")
                elif action == "revoke":
                    db.execute("UPDATE devices SET revoked=1 WHERE id=?", (subject,))
                    audit(db, "owner-deactivated", subject[:80])
                elif action == "cancel":
                    db.execute("UPDATE licenses SET cancelled=1 WHERE id=?", (subject,))
                    db.execute("UPDATE devices SET revoked=1 WHERE license_id=?", (subject,))
                    audit(db, "license-cancelled", subject[:80])
                elif action == "delete_license":
                    row = db.execute("SELECT name FROM licenses WHERE id=?", (subject,)).fetchone()
                    db.execute("DELETE FROM devices WHERE license_id=?", (subject,))
                    db.execute("DELETE FROM licenses WHERE id=?", (subject,))
                    audit(db, "account-deleted", (row["name"] if row else subject)[:80])
                elif action == "release":
                    try:
                        release = valid_release(request.form)
                        previous = db.execute("SELECT value FROM settings WHERE key='release'").fetchone()
                        if previous and release["version_code"] <= json.loads(previous[0])["version_code"]:
                            raise ValueError("Publish a higher Android version code.")
                        db.execute("INSERT OR REPLACE INTO settings VALUES('release',?)", (json.dumps(release),))
                        audit(db, "release-published", release["version"])
                    except ValueError as exc:
                        message = str(exc)
                elif action == "messenger":
                    link = request.form.get("messenger", "").strip()
                    parsed = urlparse(link)
                    if parsed.scheme != "https" or parsed.netloc not in ("m.me", "www.facebook.com", "facebook.com") or not parsed.path.strip("/") or parsed.path.startswith("/messages") or len(link) > 300:
                        abort(400)
                    db.execute("INSERT OR REPLACE INTO settings VALUES('messenger',?)", (link,))
                    audit(db, "contact-updated", "messenger")
                else:
                    abort(400)
            licenses = db.execute("SELECT l.id,l.kind,l.name,l.username,l.amount_paid,l.cancelled,count(d.id) AS active FROM licenses l LEFT JOIN devices d ON d.license_id=l.id AND d.revoked=0 GROUP BY l.id ORDER BY l.created DESC LIMIT 500").fetchall()
            devices = db.execute("SELECT d.id,d.name,d.created,d.last_used,d.revoked,l.name AS license_name FROM devices d JOIN licenses l ON l.id=d.license_id ORDER BY d.created DESC LIMIT 1000").fetchall()
            history = db.execute("SELECT action,subject,created FROM audit ORDER BY id DESC LIMIT 100").fetchall()
            settings = dict(db.execute("SELECT key,value FROM settings").fetchall())
        total_paid = sum(float(item["amount_paid"] or 0) for item in licenses)
        response = make_response(render_template("mixhub_licenses.html", licenses=licenses, devices=devices, history=history, generated=generated,
            message=message, csrf=session["website_activity_csrf"], settings=settings, total_paid=total_paid))
        response.headers["Cache-Control"] = "private, no-store"
        response.headers["X-Robots-Tag"] = "noindex, nofollow"
        return response

    def worship_technology():
        selected = request.args.get("app", "media-studio")
        if selected == "mixhub":
            return admin()
        if selected == "synthdeck":
            return app.view_functions["synthdeck_licenses"]()
        if selected == "downloads":
            return app.view_functions["software_downloads_developer_page"]()
        owner._require_website_owner()
        if selected != "media-studio":
            abort(404)
        if request.method == "POST":
            abort(405)
        return app.view_functions["media_studio_developer_page"]()

    app.add_url_rule("/ao-tool/worship-technology", "worship_technology", worship_technology, methods=["GET", "POST"])
    app.add_url_rule("/ao-tool/mixhub/licenses", "mixhub_licenses", admin, methods=["GET", "POST"])
    app.register_blueprint(api)
