"""SynthDeck Live licensing, 30-day trial tracking, and single-computer activation codes."""
import base64
from contextlib import closing, contextmanager
from datetime import datetime, timezone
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

TRIAL_SECONDS = 30 * 86400
DEFAULT_MESSENGER = "https://www.facebook.com/pijeme.franco.walawala"


def register_synthdeck_routes(app, owner):
    api = Blueprint("synthdeck_api", __name__, url_prefix="/api/v1/synthdeck")

    @contextmanager
    def database():
        path = Path(app.config.get("SYNTHDECK_DATABASE") or data_path("synthdeck_accounts.db")).resolve()
        if app.static_folder and (path == Path(app.static_folder).resolve() or Path(app.static_folder).resolve() in path.parents):
            raise RuntimeError("SynthDeck storage must be private")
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
                CREATE INDEX IF NOT EXISTS synthdeck_devices_license ON devices(license_id,revoked);
                CREATE TABLE IF NOT EXISTS installations (
                    binding TEXT PRIMARY KEY, device_name TEXT NOT NULL,
                    app_version TEXT NOT NULL DEFAULT '',
                    first_seen INTEGER NOT NULL, last_seen INTEGER NOT NULL,
                    trial_ends INTEGER NOT NULL,
                    status TEXT NOT NULL DEFAULT 'trial',
                    license_id TEXT NOT NULL DEFAULT '');
                CREATE TABLE IF NOT EXISTS signing (id INTEGER PRIMARY KEY CHECK(id=1), private_key BLOB NOT NULL);
                CREATE TABLE IF NOT EXISTS attempts (key TEXT PRIMARY KEY, bucket INTEGER NOT NULL, count INTEGER NOT NULL);
                CREATE TABLE IF NOT EXISTS settings (key TEXT PRIMARY KEY, value TEXT NOT NULL);
                CREATE TABLE IF NOT EXISTS audit (id INTEGER PRIMARY KEY AUTOINCREMENT, action TEXT NOT NULL, subject TEXT NOT NULL, created INTEGER NOT NULL);
            """)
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

    def account(username):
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
        tag = hmac.new(secret(), ("synthdeck-v1\0" + username + "\0" + password).encode(), hashlib.sha256).hexdigest()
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

    def device_limit_for(license_row):
        return 2 if license_row["kind"] == "iowo" else 1

    def get_messenger(db):
        row = db.execute("SELECT value FROM settings WHERE key='messenger'").fetchone()
        return row[0] if row else DEFAULT_MESSENGER

    def signed(db, license_row, device):
        row = db.execute("SELECT private_key FROM signing WHERE id=1").fetchone()
        if row:
            key = serialization.load_der_private_key(row[0], password=None)
        else:
            key = rsa.generate_private_key(public_exponent=65537, key_size=3072)
            db.execute("INSERT INTO signing VALUES(1,?)", (key.private_bytes(serialization.Encoding.DER, serialization.PrivateFormat.PKCS8, serialization.NoEncryption()),))
        limit = device_limit_for(license_row)
        payload = json.dumps({"v": 1, "product": "synthdeck", "kind": license_row["kind"], "account_id": license_row["id"],
            "device_id": device["id"], "binding": device["binding"], "name": license_row["name"],
            "username": license_row["username"], "device_limit": limit, "lifetime": True, "issued": int(time.time())},
            sort_keys=True, separators=(",", ":")).encode()
        encode = lambda value: base64.b64encode(value).decode("ascii")
        return {"payload": encode(payload), "signature": encode(key.sign(payload, padding.PKCS1v15(), hashes.SHA256())),
                "public_key": encode(key.public_key().public_bytes(serialization.Encoding.DER, serialization.PublicFormat.SubjectPublicKeyInfo))}

    def snapshot(db, license_row, device):
        limit = device_limit_for(license_row)
        devices = [dict(r) for r in db.execute("SELECT id AS device_id,name,created,last_used FROM devices WHERE license_id=? AND revoked=0 ORDER BY created,id", (license_row["id"],))]
        return {"ok": True, "kind": license_row["kind"], "name": license_row["name"], "username": license_row["username"],
                "device_id": device["id"], "device_limit": limit, "remaining": max(0, limit - len(devices)),
                "devices": devices, "messenger": get_messenger(db), "license": signed(db, license_row, device)}

    @api.before_request
    def authenticate():
        if request.endpoint == "synthdeck_api.info":
            return None
        if not secret():
            return error("Activation service is not configured.", 503)
        if request.method != "POST" or request.content_length is None or request.content_length > 8192:
            return error("A small JSON POST is required.", 400)
        body = request.get_json(silent=True)
        if not isinstance(body, dict):
            return error("A JSON object is required.", 400)
        if request.endpoint in ("synthdeck_api.trial", "synthdeck_api.activate", "synthdeck_api.activate_code"):
            return None
        header = request.headers.get("Authorization", "")
        token = header[7:] if header.startswith("Bearer ") else ""
        if not re.fullmatch(r"[A-Za-z0-9_-]{43}", token):
            return error("Activation required.", 401)
        with database() as db:
            device = db.execute("SELECT * FROM devices WHERE token_hash=? AND revoked=0", (digest(token),)).fetchone()
            license_row = db.execute("SELECT * FROM licenses WHERE id=? AND cancelled=0", (device["license_id"],)).fetchone() if device else None
        if not license_row:
            return error("This computer was released or deactivated. Activate again to continue.", 401)
        if license_row["kind"] == "iowo":
            if owner.sync_from_sheets_if_needed() is False:
                return error("Account service temporarily unavailable.", 503)
            profile = account(license_row["username"])
            if not profile or not hmac.compare_digest(profile["tag"], device["credential_tag"]):
                return error("Sign in again to confirm your IOWO account.", 401)
        if body.get("binding") != device["binding"]:
            return error("Activation belongs to another computer.", 401)
        g.synthdeck_device, g.synthdeck_license = dict(device), dict(license_row)

    @api.after_request
    def private(response):
        response.headers["Cache-Control"] = "private, no-store"
        response.headers["X-Content-Type-Options"] = "nosniff"
        response.headers["X-Robots-Tag"] = "noindex, nofollow"
        return response

    @api.post("/trial")
    def trial():
        body = request.get_json()
        try:
            binding = field(body, "binding", 64).lower()
            name = field(body, "device_name", 100)
            if not re.fullmatch(r"[a-f0-9]{64}", binding):
                raise ValueError("Invalid computer registration.")
        except ValueError as exc:
            return error(str(exc), 400)
        app_version = str(body.get("app_version") or "").strip()[:40]
        now = int(time.time())
        with database() as db:
            db.execute("BEGIN IMMEDIATE")
            existing = db.execute("SELECT * FROM installations WHERE binding=?", (binding,)).fetchone()
            active_dev = db.execute(
                "SELECT d.license_id, l.kind FROM devices d JOIN licenses l ON l.id=d.license_id "
                "WHERE d.binding=? AND d.revoked=0 AND l.cancelled=0 LIMIT 1", (binding,)).fetchone()
            status_val = ("iowo" if active_dev["kind"] == "iowo" else "paid") if active_dev else "trial"
            lic_id = active_dev["license_id"] if active_dev else ""
            if existing:
                db.execute("UPDATE installations SET device_name=?, app_version=?, last_seen=?, status=?, license_id=? WHERE binding=?",
                           (name, app_version or existing["app_version"], now, status_val, lic_id, binding))
                first_seen, trial_ends = existing["first_seen"], existing["trial_ends"]
            else:
                first_seen, trial_ends = now, now + TRIAL_SECONDS
                db.execute("INSERT INTO installations(binding,device_name,app_version,first_seen,last_seen,trial_ends,status,license_id) VALUES(?,?,?,?,?,?,?,?)",
                           (binding, name, app_version, first_seen, now, trial_ends, status_val, lic_id))
                audit(db, "trial-started", name[:80])
            messenger = get_messenger(db)
        remaining_sec = max(0, trial_ends - now)
        days_left = (remaining_sec + 86399) // 86400 if remaining_sec > 0 else 0
        return jsonify(ok=True, status=status_val, trial_started=first_seen, trial_ends=trial_ends,
                       days_remaining=days_left, expired=(remaining_sec <= 0 and status_val == "trial"),
                       messenger=messenger)

    def activate_device(body, profile=None):
        try:
            binding, name = field(body, "binding", 64).lower(), field(body, "device_name", 100)
            if not re.fullmatch(r"[a-f0-9]{64}", binding):
                raise ValueError("Invalid computer registration.")
        except ValueError as exc:
            return error(str(exc), 400)
        app_version = str(body.get("app_version") or "").strip()[:40]
        now = int(time.time())
        with database() as db:
            db.execute("BEGIN IMMEDIATE")
            if profile:
                license_id, tag = profile["id"], profile["tag"]
                db.execute("INSERT INTO licenses(id,kind,name,username,amount_paid,created) VALUES(?,?,?,?,0,?) ON CONFLICT(id) DO UPDATE SET name=excluded.name",
                           (license_id, "iowo", profile["name"], profile["username"], now))
            else:
                code = body.get("code", "").strip().upper().replace("-", "")
                row = db.execute("SELECT id FROM licenses WHERE code_hash=? AND kind='external' AND cancelled=0", (digest(code),)).fetchone()
                if not row:
                    return error("Invalid or cancelled activation code.", 401)
                license_id, tag = row["id"], "external-v1"
            license_row = db.execute("SELECT * FROM licenses WHERE id=? AND cancelled=0", (license_id,)).fetchone()
            if not license_row:
                return error("This license is unavailable. Please message the developer.", 403)
            limit = device_limit_for(license_row)
            old = db.execute("SELECT * FROM devices WHERE license_id=? AND binding=?", (license_id, binding)).fetchone()
            if not old or old["revoked"]:
                count = db.execute("SELECT count(*) FROM devices WHERE license_id=? AND revoked=0", (license_id,)).fetchone()[0]
                if count >= limit:
                    if license_row["kind"] == "external":
                        return error("This activation code is already used on another computer. Each code can only be installed on one computer. Please message the developer to release the previous device.", 409)
                    return error("Device limit reached for this IOWO account. Please message the developer to release an unused computer.", 409)
            nonce = old["nonce"] if old and not old["revoked"] and old["credential_tag"] == tag else secrets.token_hex(16)
            token = base64.urlsafe_b64encode(hmac.new(secret(), ("synthdeck-token-v1\0" + license_id + "\0" + binding + "\0" + tag + "\0" + nonce).encode(), hashlib.sha256).digest()).decode().rstrip("=")
            device_id = old["id"] if old else secrets.token_hex(16)
            db.execute("INSERT INTO devices VALUES(?,?,?,?,?,?,?,?,?,0) ON CONFLICT(license_id,binding) DO UPDATE SET name=excluded.name,token_hash=excluded.token_hash,credential_tag=excluded.credential_tag,nonce=excluded.nonce,last_used=excluded.last_used,revoked=0",
                       (device_id, license_id, binding, name, digest(token), tag, nonce, now, now))
            inst_status = "iowo" if license_row["kind"] == "iowo" else "paid"
            db.execute("INSERT INTO installations(binding,device_name,app_version,first_seen,last_seen,trial_ends,status,license_id) VALUES(?,?,?,?,?,?,?,?) "
                       "ON CONFLICT(binding) DO UPDATE SET device_name=excluded.device_name, app_version=CASE WHEN excluded.app_version<>'' THEN excluded.app_version ELSE installations.app_version END, last_seen=excluded.last_seen, status=excluded.status, license_id=excluded.license_id",
                       (binding, name, app_version, now, now, now + TRIAL_SECONDS, inst_status, license_id))
            device = db.execute("SELECT * FROM devices WHERE id=?", (device_id,)).fetchone()
            result = snapshot(db, license_row, device)
            result["token"] = token
            audit(db, "activated", f"{license_row['name']} ({name})"[:120])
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
        if not re.fullmatch(r"SYNTHDECK[A-F0-9]{40}", code):
            return error("Enter a valid SynthDeck Live activation code.", 400)
        if limited("code:" + digest(code)):
            return error("Too many attempts. Try again later.", 429)
        return activate_device(body)

    @api.post("/status")
    def status():
        now = int(time.time())
        with database() as db:
            db.execute("BEGIN IMMEDIATE")
            device = db.execute("SELECT * FROM devices WHERE id=? AND revoked=0", (g.synthdeck_device["id"],)).fetchone()
            license_row = db.execute("SELECT * FROM licenses WHERE id=? AND cancelled=0", (g.synthdeck_license["id"],)).fetchone()
            if not device or not license_row:
                return error("This computer was released or deactivated.", 401)
            db.execute("UPDATE devices SET last_used=? WHERE id=?", (now, device["id"]))
            db.execute("UPDATE installations SET last_seen=? WHERE binding=?", (now, device["binding"]))
            result = snapshot(db, license_row, device)
        return jsonify(result)

    @api.post("/deactivate")
    def deactivate():
        subject = request.get_json().get("device_id", g.synthdeck_device["id"])
        if not isinstance(subject, str) or len(subject) > 80:
            return error("Invalid device.", 400)
        with database() as db:
            db.execute("BEGIN IMMEDIATE")
            actor = db.execute("SELECT 1 FROM devices WHERE id=? AND revoked=0", (g.synthdeck_device["id"],)).fetchone()
            if not actor:
                return error("This device was already deactivated.", 401)
            dev = db.execute("SELECT binding FROM devices WHERE id=? AND license_id=? AND revoked=0", (subject, g.synthdeck_license["id"])).fetchone()
            if not dev:
                return error("Device not found for this license.", 404)
            db.execute("UPDATE devices SET revoked=1 WHERE id=?", (subject,))
            db.execute("UPDATE installations SET status='trial', license_id='' WHERE binding=?", (dev["binding"],))
            audit(db, "user-released", subject)
        return jsonify(ok=True, deactivated=subject)

    @api.get("/info")
    def info():
        with database() as db:
            messenger = get_messenger(db)
        return jsonify(ok=True, messenger=messenger, trial_days=30)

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
                        generated = "SYNTHDECK-" + "-".join(raw[i:i+5] for i in range(0, len(raw), 5))
                        license_id = "ext_" + secrets.token_hex(16)
                        db.execute("INSERT INTO licenses(id,kind,name,code_hash,amount_paid,created) VALUES(?,?,?,?,?,?)",
                                   (license_id, "external", name, digest("SYNTHDECK" + raw), amount, int(time.time())))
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
                    dev = db.execute("SELECT binding, name FROM devices WHERE id=?", (subject,)).fetchone()
                    db.execute("UPDATE devices SET revoked=1 WHERE id=?", (subject,))
                    if dev:
                        db.execute("UPDATE installations SET status='trial', license_id='' WHERE binding=?", (dev["binding"],))
                    audit(db, "device-released", (dev["name"] if dev else subject)[:80])
                elif action == "cancel":
                    devs = db.execute("SELECT binding FROM devices WHERE license_id=?", (subject,)).fetchall()
                    db.execute("UPDATE licenses SET cancelled=1 WHERE id=?", (subject,))
                    db.execute("UPDATE devices SET revoked=1 WHERE license_id=?", (subject,))
                    for d in devs:
                        db.execute("UPDATE installations SET status='trial', license_id='' WHERE binding=?", (d["binding"],))
                    audit(db, "license-cancelled", subject[:80])
                elif action == "delete_license":
                    row = db.execute("SELECT name FROM licenses WHERE id=?", (subject,)).fetchone()
                    devs = db.execute("SELECT binding FROM devices WHERE license_id=?", (subject,)).fetchall()
                    db.execute("DELETE FROM devices WHERE license_id=?", (subject,))
                    db.execute("DELETE FROM licenses WHERE id=?", (subject,))
                    for d in devs:
                        db.execute("UPDATE installations SET status='trial', license_id='' WHERE binding=?", (d["binding"],))
                    audit(db, "account-deleted", (row["name"] if row else subject)[:80])
                elif action == "delete_installation":
                    row = db.execute("SELECT device_name FROM installations WHERE binding=?", (subject,)).fetchone()
                    db.execute("DELETE FROM installations WHERE binding=?", (subject,))
                    audit(db, "installation-deleted", (row["device_name"] if row else subject)[:80])
                elif action == "messenger":
                    link = request.form.get("messenger", "").strip()
                    parsed = urlparse(link)
                    if parsed.scheme != "https" or parsed.netloc not in ("m.me", "www.facebook.com", "facebook.com") or not parsed.path.strip("/") or parsed.path.startswith("/messages") or len(link) > 300:
                        abort(400)
                    db.execute("INSERT OR REPLACE INTO settings VALUES('messenger',?)", (link,))
                    audit(db, "contact-updated", "messenger")
                else:
                    abort(400)
            licenses = db.execute(
                "SELECT l.id,l.kind,l.name,l.username,l.amount_paid,l.cancelled,l.created,count(d.id) AS active "
                "FROM licenses l LEFT JOIN devices d ON d.license_id=l.id AND d.revoked=0 "
                "GROUP BY l.id ORDER BY l.created DESC LIMIT 500").fetchall()
            devices = db.execute(
                "SELECT d.id,d.name,d.created,d.last_used,d.revoked,l.name AS license_name,l.kind AS license_kind "
                "FROM devices d JOIN licenses l ON l.id=d.license_id ORDER BY d.created DESC LIMIT 1000").fetchall()
            installations = db.execute(
                "SELECT i.binding,i.device_name,i.app_version,i.first_seen,i.last_seen,i.trial_ends,i.status,i.license_id,"
                "COALESCE(l.name,'') AS license_name, COALESCE(l.amount_paid,0) AS amount_paid "
                "FROM installations i LEFT JOIN licenses l ON l.id=i.license_id "
                "ORDER BY i.last_seen DESC LIMIT 1000").fetchall()
            history = db.execute("SELECT action,subject,created FROM audit ORDER BY id DESC LIMIT 100").fetchall()
            settings = dict(db.execute("SELECT key,value FROM settings").fetchall())
        now = int(time.time())
        total_paid = sum(float(item["amount_paid"] or 0) for item in licenses)
        trial_count = sum(1 for inst in installations if inst["status"] == "trial")
        paid_count = sum(1 for item in licenses if item["kind"] == "external" and not item["cancelled"])
        iowo_count = sum(1 for item in licenses if item["kind"] == "iowo" and not item["cancelled"])
        datefmt = lambda value: datetime.fromtimestamp(value, timezone.utc).strftime("%Y-%m-%d %H:%M UTC") if value else "—"
        response = make_response(render_template(
            "synthdeck_licenses.html",
            licenses=licenses, devices=devices, installations=installations, history=history,
            generated=generated, message=message, csrf=session["website_activity_csrf"],
            settings=settings, now=now, total_paid=total_paid, trial_count=trial_count,
            paid_count=paid_count, iowo_count=iowo_count, datefmt=datefmt))
        response.headers["Cache-Control"] = "private, no-store"
        response.headers["X-Robots-Tag"] = "noindex, nofollow"
        return response

    app.add_url_rule("/ao-tool/synthdeck/licenses", "synthdeck_licenses", admin, methods=["GET", "POST"])
    app.register_blueprint(api)
    return admin
