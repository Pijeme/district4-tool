"""Isolated SQLite/Flask tests: no real accounts, server or credentials."""
import base64
from contextlib import contextmanager, closing
from concurrent.futures import ThreadPoolExecutor
import hashlib
import hmac
import importlib.util
import io
import json
from pathlib import Path
import re
import secrets
import sqlite3
import sys
import tempfile
import types
import unittest
from unittest.mock import patch
from urllib.error import HTTPError

from flask import Flask, abort, request, session, g, render_template
from jinja2 import ChoiceLoader, DictLoader
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import padding

# In the website repository runtime_config is imported normally. The standalone
# integration bundle uses only explicit temporary database paths in these tests.
if importlib.util.find_spec("runtime_config") is None:
    runtime = types.ModuleType("runtime_config")
    runtime.data_path = lambda name: (_ for _ in ()).throw(AssertionError("Tests must supply a temporary database"))
    sys.modules["runtime_config"] = runtime
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from mixhub_api import register_mixhub_routes
import mixhub_api

@contextmanager
def connect(path):
    with closing(sqlite3.connect(path)) as db:
        with db:
            yield db


class MixHubTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        self.accounts = self.root / "accounts.db"
        with connect(self.accounts) as db:
            db.execute("CREATE TABLE sheet_accounts_cache(username,password,name,position,sex,age)")
            db.executemany("INSERT INTO sheet_accounts_cache VALUES(?,?,?,?,?,?)", [
                ("Pastor", "test-password", "Pastor", "Pastor", "church", "1"),
                ("Member", "test-password", "Member", "Member", "", ""),
                ("Pijeme", "test-password", "Developer", "Area Overseer", "", ""),
                ("NoRole", "test-password", "No role", "", "", ""),
                ("Duplicate", "test-password", "First", "", "", ""),
                (" duplicate ", "other-password", "Second", "", "", "")])
        self.app = Flask(__name__, template_folder=str(Path(__file__).resolve().parents[1] / "templates"))
        self.app.secret_key = secrets.token_hex(32)
        self.app.config.update(TESTING=True, MIXHUB_DATABASE=str(self.root / "mixhub.db"), MIXHUB_UPDATE_DIR=str(self.root / "updates"))
        self.connections = []
        def get_db():
            if "test_accounts" not in g:
                g.test_accounts = sqlite3.connect(self.accounts)
                g.test_accounts.row_factory = sqlite3.Row
            return g.test_accounts
        @self.app.teardown_appcontext
        def close_db(error=None):
            db = g.pop("test_accounts", None)
            if db is not None:
                db.close()
        def guard(write=False):
            if session.get("ao_username") != "Pijeme":
                abort(403)
            if write and not hmac.compare_digest(request.form.get("csrf_token", ""), session.get("website_activity_csrf", "missing")):
                abort(400)
        self.owner = types.SimpleNamespace(get_db=get_db, sync_from_sheets_if_needed=lambda: True, _require_website_owner=guard)
        # This isolated Flask app does not register the rest of the website's
        # navigation endpoints. Render the real shared workspace with a minimal base.
        self.app.jinja_loader = ChoiceLoader([
            DictLoader({"base.html": "<title>{% block title %}{% endblock %}</title><main>{% block content %}{% endblock %}</main>"}),
            self.app.jinja_loader,
        ])
        for endpoint in ("media_studio_licenses", "media_studio_maintenance_page",
                         "media_studio_admin.index", "media_studio_import", "media_studio_duplicates"):
            self.app.add_url_rule("/test/" + endpoint, endpoint, lambda: "")
        @self.app.get("/ao-tool/media-studio")
        def media_studio_developer_page():
            guard()
            return render_template("media_studio_developer.html",
                lyrics_status=types.SimpleNamespace(total=0, artists=0, languages={}),
                lyrics_job={}, lyrics_csrf=session.get("website_activity_csrf", ""),
                diag_stats={"total": 0, "song": 0, "sermon": 0, "avg_ms": 0},
                diag_rows=[], diag_filter="")
        register_mixhub_routes(self.app, self.owner)
        self.client = self.app.test_client()

    def tearDown(self):
        self.temp.cleanup()

    def activate(self, username="Member", binding="a"*64, client=None, password="test-password"):
        return (client or self.client).post("/api/v1/mixhub/activate", json={"username": username, "password": password, "binding": binding, "device_name": "Synthetic Android"})

    def post(self, route, record, binding="a"*64, **kwargs):
        return self.client.post("/api/v1/mixhub/"+route, json={"binding": binding, **kwargs}, headers={"Authorization": "Bearer "+record["token"]})

    def admin(self, **fields):
        with self.client.session_transaction() as s:
            s["ao_username"], s["website_activity_csrf"] = "Pijeme", "synthetic-csrf"
        return self.client.post("/ao-tool/mixhub/licenses", data={"csrf_token": "synthetic-csrf", **fields})

    def code(self):
        result = self.admin(action="generate", name="Synthetic church")
        self.assertEqual(result.status_code, 200)
        code = re.search(r"MIXHUB-(?:[A-F0-9]{5}-){7}[A-F0-9]{5}", result.get_data(as_text=True)).group(0)
        return code

    def use_code(self, code, binding="a"*64, client=None):
        return (client or self.client).post("/api/v1/mixhub/activate-code", json={"code": code, "binding": binding, "device_name": "Synthetic Android"})

    def verify(self, response):
        license_data = response["license"]
        payload = base64.b64decode(license_data["payload"])
        key = serialization.load_der_public_key(base64.b64decode(license_data["public_key"]))
        key.verify(base64.b64decode(license_data["signature"]), payload, padding.PKCS1v15(), hashes.SHA256())
        return json.loads(payload)

    def test_all_roles_and_developer_donation_exemption(self):
        for name in ("Pastor", "Member", "NoRole", "Pijeme"):
            with self.subTest(name=name):
                response = self.activate(name)
                self.assertEqual(response.status_code, 200)
                grant = self.verify(response.json)
                self.assertEqual(grant["support_eligible"], name != "Pijeme")
                self.assertTrue(grant["lifetime"])
                self.assertEqual(grant["product"], "mixhub")
                self.assertNotIn("password", json.dumps(response.json))

    def test_invalid_accounts_and_binding(self):
        self.assertEqual(self.activate(password="wrong").status_code, 401)
        self.assertEqual(self.activate("Duplicate").status_code, 401)
        self.assertEqual(self.activate("unknown").status_code, 401)
        self.assertEqual(self.activate(binding="invalid").status_code, 400)

    def test_iowo_two_seats_and_identical_retry(self):
        first = self.activate().json
        retry = self.activate().json
        self.assertEqual(first["device_id"], retry["device_id"])
        self.assertEqual(first["token"], retry["token"])
        self.assertEqual(retry["remaining"], 1)
        self.assertEqual(self.activate(binding="b"*64).json["remaining"], 0)
        self.assertEqual(self.activate(binding="c"*64).status_code, 409)

    def test_lifetime_code_two_seats_and_replacement(self):
        code = self.code()
        first = self.use_code(code).json
        self.assertFalse(self.verify(first)["support_eligible"])
        second = self.use_code(code, "b"*64).json
        self.assertEqual(second["remaining"], 0)
        self.assertEqual(self.use_code(code, "c"*64).status_code, 409)
        self.assertEqual(self.post("deactivate", first, device_id=second["device_id"]).status_code, 200)
        self.assertEqual(self.use_code(code, "c"*64).status_code, 200)
        self.assertEqual(self.post("status", second, binding="b"*64).status_code, 401)
        # Full activation codes are not stored, or shown on subsequent dashboard GETs.
        with connect(self.root / "mixhub.db") as db:
            dump = "\n".join(db.iterdump())
        self.assertNotIn(code.replace("-", ""), dump)
        self.assertNotIn(code, self.client.get("/ao-tool/mixhub/licenses").get_data(as_text=True))

    def test_self_deactivation_and_owner_release(self):
        first = self.activate().json
        self.assertEqual(self.post("deactivate", first).status_code, 200)
        self.assertEqual(self.post("status", first).status_code, 401)
        revived = self.activate().json
        self.assertNotEqual(first["token"], revived["token"])
        self.assertEqual(self.post("status", first).status_code, 401)
        self.assertEqual(revived["remaining"], 1)
        self.admin(action="revoke", subject=revived["device_id"])
        self.assertEqual(self.post("status", revived).status_code, 401)

    def test_account_separation_and_binding(self):
        member, pastor = self.activate().json, self.activate("Pastor", "b"*64).json
        self.assertEqual(self.post("deactivate", member, device_id=pastor["device_id"]).status_code, 404)
        self.assertEqual(self.post("status", member, binding="b"*64).status_code, 401)
        self.assertEqual(len(self.post("status", member).json["devices"]), 1)

    def test_credential_changes_and_outage(self):
        member = self.activate().json
        self.owner.sync_from_sheets_if_needed = lambda: False
        self.assertEqual(self.post("status", member).status_code, 503)
        self.owner.sync_from_sheets_if_needed = lambda: True
        with connect(self.accounts) as db:
            db.execute("UPDATE sheet_accounts_cache SET password='changed' WHERE username='Member'")
        self.assertEqual(self.post("status", member).status_code, 401)

    def test_code_cancellation(self):
        code = self.code()
        first = self.use_code(code).json
        with connect(self.root / "mixhub.db") as db:
            license_id = db.execute("SELECT id FROM licenses WHERE kind='external'").fetchone()[0]
        self.admin(action="cancel", subject=license_id)
        self.assertEqual(self.post("status", first).status_code, 401)
        self.assertEqual(self.use_code(code, "b"*64).status_code, 401)

    def test_concurrent_code_activation_never_overallocates(self):
        code = self.code()
        def register(i):
            with self.app.test_client() as client:
                return self.use_code(code, f"{i:064x}", client).status_code
        with ThreadPoolExecutor(max_workers=4) as pool:
            results = list(pool.map(register, range(1, 5)))
        self.assertEqual(sorted(results), [200, 200, 409, 409])

    def test_rate_limit(self):
        for _ in range(10):
            self.assertEqual(self.activate(password="wrong").status_code, 401)
        self.assertEqual(self.activate().status_code, 429)

    def test_worship_technology_workspace(self):
        workspace = "/ao-tool/worship-technology"
        self.assertEqual(self.client.get(workspace).status_code, 403)
        self.assertEqual(self.client.get(workspace + "?app=mixhub").status_code, 403)
        with self.client.session_transaction() as s:
            s["ao_username"], s["website_activity_csrf"] = "Pijeme", "synthetic-csrf"
        media = self.client.get(workspace)
        self.assertEqual(media.status_code, 200)
        media_page = media.get_data(as_text=True)
        self.assertIn("Master Lyrics", media_page)
        self.assertIn("Voice Diagnostics Inbox", media_page)
        self.assertIn("No diagnostic reports received yet.", media_page)
        self.assertIn('app=media-studio" aria-current="page"', media_page)
        self.assertIn("Worship MixHub", media_page)
        self.assertEqual(self.client.get("/ao-tool/media-studio").status_code, 200)
        response = self.client.get(workspace + "?app=mixhub")
        page = response.get_data(as_text=True)
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.headers["Cache-Control"], "private, no-store")
        self.assertIn("Worship Technology", page)
        self.assertIn("Worship Media Studio", page)
        self.assertIn("Worship MixHub", page)
        self.assertIn('app=mixhub" aria-current="page"', page)
        self.assertIn('action="/ao-tool/worship-technology?app=mixhub"', page)
        self.assertEqual(self.client.post(workspace + "?app=mixhub", data={"action": "generate", "name": "Synthetic church"}).status_code, 400)
        response = self.client.post(workspace + "?app=mixhub", data={"action": "generate", "name": "Synthetic church", "csrf_token": "synthetic-csrf"})
        self.assertEqual(response.status_code, 200)
        self.assertIn("Lifetime code created", response.get_data(as_text=True))
        self.assertNotIn("Lifetime code created", self.client.get(workspace + "?app=mixhub").get_data(as_text=True))
        self.assertEqual(self.client.post(workspace, data={"csrf_token": "synthetic-csrf"}).status_code, 405)
        self.assertEqual(self.client.get(workspace + "?app=unknown").status_code, 404)
        self.assertEqual(self.client.get("/ao-tool/mixhub/licenses").status_code, 200)

    def test_owner_guard_and_csrf(self):
        self.assertEqual(self.client.get("/ao-tool/mixhub/licenses").status_code, 403)
        with self.client.session_transaction() as s:
            s["ao_username"] = "Pijeme"
            s["website_activity_csrf"] = "synthetic-csrf"
        self.assertEqual(self.client.post("/ao-tool/mixhub/licenses", data={"action": "generate", "name": "test"}).status_code, 400)

    def test_public_update_metadata_and_contact(self):
        response = self.client.get("/api/v1/mixhub/updates/latest")
        self.assertEqual(response.status_code, 200)
        self.assertIsNone(response.json["release"])
        self.assertIn("no-store", response.headers["Cache-Control"])
        self.admin(action="messenger", messenger="https://www.facebook.com/pijeme.franco.walawala")
        self.assertEqual(self.client.get("/api/v1/mixhub/updates/latest").json["messenger"], "https://www.facebook.com/pijeme.franco.walawala")
        release = dict(action="release", version="0.3.15", version_code="315", url="https://github.com/Pijeme/worship-mixhub/releases/download/v0.3.15/Worship-MixHub-0.3.15.apk", sha256="a"*64, notes="Synthetic release")
        self.admin(**release)
        self.assertEqual(self.client.get("/api/v1/mixhub/updates/latest").json["release"]["version_code"], 315)
        self.admin(**{**release, "version_code": "314", "url": "https://example.com/app.apk"})
        self.assertEqual(self.client.get("/api/v1/mixhub/updates/latest").json["release"]["version_code"], 315)

    def test_unconfigured_service_and_malformed_requests(self):
        self.app.secret_key = "change-this-secret-key-123"
        self.assertEqual(self.activate().status_code, 503)
        self.app.secret_key = secrets.token_hex(32)
        self.assertEqual(self.client.post("/api/v1/mixhub/activate", json=[]).status_code, 400)
        self.assertEqual(self.client.post("/api/v1/mixhub/activate", data="x"*8193, content_type="application/json").status_code, 400)
    def publish_apk(self, content=b"synthetic APK bytes", upload=True):
        sha = hashlib.sha256(content).hexdigest()
        fields = dict(action="release", version="0.3.16", version_code="316",
                      url="https://github.com/Pijeme/worship-mixhub/releases/download/v0.3.16/Worship-MixHub-0.3.16.apk", sha256=sha)
        if upload:
            fields["apk"] = (io.BytesIO(content), "Worship-MixHub-0.3.16.apk")
        return sha, self.admin(**fields)

    def test_private_release_upload_and_public_download(self):
        sha, response = self.publish_apk()
        self.assertEqual(response.status_code, 200)
        metadata = self.client.get("/api/v1/mixhub/updates/latest").json["release"]
        self.assertEqual(metadata["download_url"], mixhub_api.UPDATE_BASE + sha + ".apk")
        anonymous = self.app.test_client()
        with patch("mixhub_api._update_open", side_effect=AssertionError("Cached APK must not call GitHub")):
            response = anonymous.get("/api/v1/mixhub/updates/apk/" + sha + ".apk")
            self.assertEqual(response.status_code, 200)
            self.assertEqual(response.data, b"synthetic APK bytes")
            self.assertIn("no-store", response.headers["Cache-Control"])
            self.assertEqual(response.mimetype, "application/vnd.android.package-archive")
            response.close()
            response = anonymous.get("/api/v1/mixhub/updates/apk/" + sha + ".apk", headers={"Range": "bytes=0-3"})
            self.assertEqual(response.status_code, 206)
            self.assertEqual(response.data, b"synt")
            response.close()
        self.assertEqual(anonymous.get("/api/v1/mixhub/updates/apk/" + "0"*64 + ".apk").status_code, 404)

    def test_direct_website_upload_needs_no_github_release(self):
        content = b"synthetic direct website APK"
        sha = hashlib.sha256(content).hexdigest()
        result = self.admin(action="release", version="0.3.16", version_code="316", url="", sha256=sha,
                            apk=(io.BytesIO(content), "Worship-MixHub-0.3.16.apk"))
        self.assertEqual(result.status_code, 200)
        release = self.client.get("/api/v1/mixhub/updates/latest").json["release"]
        self.assertEqual(release["url"], mixhub_api.UPDATE_BASE + sha + ".apk")
        response = self.app.test_client().get("/api/v1/mixhub/updates/apk/" + sha + ".apk")
        self.assertEqual(response.data, content)
        response.close()
        result = self.admin(action="release", version="0.3.17", version_code="317", url="", sha256="b"*64)
        self.assertIn("Attach the APK", result.get_data(as_text=True))
        self.assertEqual(self.client.get("/api/v1/mixhub/updates/latest").json["release"]["version_code"], 316)

    def test_bad_upload_does_not_publish(self):
        result = self.admin(action="release", version="0.3.16", version_code="316",
                            url="https://github.com/Pijeme/worship-mixhub/releases/download/v0.3.16/app.apk",
                            sha256="a"*64, apk=(io.BytesIO(b"wrong bytes"), "app.apk"))
        self.assertIn("checksum does not match", result.get_data(as_text=True))
        self.assertIsNone(self.client.get("/api/v1/mixhub/updates/latest").json["release"])
        self.assertEqual(list((self.root / "updates").iterdir()), [])
        client = self.app.test_client()
        self.assertEqual(client.post("/ao-tool/mixhub/licenses", data={"action": "release", "apk": (io.BytesIO(b"bytes"), "app.apk")}).status_code, 403)

    def test_missing_or_corrupted_cached_apk_fails_closed(self):
        sha, _ = self.publish_apk(upload=False)
        route = "/api/v1/mixhub/updates/apk/" + sha + ".apk"
        with patch.dict("os.environ", {"MIXHUB_GITHUB_TOKEN": ""}):
            self.assertEqual(self.client.get(route).status_code, 503)
            directory = self.root / "updates"
            (directory / (sha + ".apk")).write_bytes(b"changed bytes")
            self.assertEqual(self.client.get(route).status_code, 503)

    def test_server_github_token_is_not_forwarded_or_exposed(self):
        content = b"synthetic APK bytes"
        sha, _ = self.publish_apk(content, upload=False)
        self.app.config["MIXHUB_GITHUB_TOKEN"] = "synthetic-server-token"
        metadata = dict(tag_name="v0.3.16", draft=False, assets=[dict(id=123, name="Worship-MixHub-0.3.16.apk", state="uploaded", size=len(content), digest="sha256:" + sha)])
        class Response(io.BytesIO):
            status = 200
        calls = []
        def github(request):
            calls.append(request)
            if "/releases/tags/" in request.full_url:
                return Response(json.dumps(metadata).encode())
            if "/releases/assets/" in request.full_url:
                raise HTTPError(request.full_url, 302, "Found", {"Location": "https://release-assets.githubusercontent.com/synthetic?signature=temporary"}, io.BytesIO())
            return Response(content)
        with patch("mixhub_api._update_open", side_effect=github):
            response = self.app.test_client().get("/api/v1/mixhub/updates/apk/" + sha + ".apk")
            self.assertEqual(response.status_code, 200)
            self.assertEqual(response.data, content)
            self.assertNotIn("synthetic-server-token", str(response.headers))
            response.close()
        self.assertEqual(calls[0].get_header("Authorization"), "Bearer synthetic-server-token")
        self.assertEqual(calls[1].get_header("Authorization"), "Bearer synthetic-server-token")
        self.assertIsNone(calls[2].get_header("Authorization"))
        self.assertNotIn("synthetic-server-token", self.client.get("/api/v1/mixhub/updates/latest").get_data(as_text=True))

    def test_github_redirect_and_checksum_failures_are_not_cached(self):
        sha, _ = self.publish_apk(upload=False)
        self.app.config["MIXHUB_GITHUB_TOKEN"] = "synthetic-server-token"
        metadata = dict(tag_name="v0.3.16", draft=False, assets=[dict(id=123, name="Worship-MixHub-0.3.16.apk", state="uploaded", size=19)])
        class Response(io.BytesIO):
            status = 200
        for location in ("http://release-assets.githubusercontent.com/file", "https://evil.example/file", "https://api.github.com/anything", "https://user@release-assets.githubusercontent.com/file"):
            with self.subTest(location=location):
                with patch("mixhub_api._update_open", side_effect=[Response(json.dumps(metadata).encode()), HTTPError("https://api.github.com", 302, "Found", {"Location": location}, io.BytesIO())]):
                    response = self.client.get("/api/v1/mixhub/updates/apk/" + sha + ".apk")
                    self.assertEqual(response.status_code, 503)
                    self.assertNotIn("synthetic-server-token", response.get_data(as_text=True))
        with patch("mixhub_api._update_open", side_effect=[Response(json.dumps(metadata).encode()), Response(b"wrong APK")]):
            self.assertEqual(self.client.get("/api/v1/mixhub/updates/apk/" + sha + ".apk").status_code, 503)
        self.assertEqual(list((self.root / "updates").iterdir()), [])

    def test_oversize_upload_is_discarded(self):
        with patch.object(mixhub_api, "MAX_APK_BYTES", 4):
            sha, result = self.publish_apk()
        self.assertIn("150 MB limit", result.get_data(as_text=True))
        self.assertIsNone(self.client.get("/api/v1/mixhub/updates/latest").json["release"])
        self.assertEqual(list((self.root / "updates").iterdir()), [])


if __name__ == "__main__":
    unittest.main(verbosity=2)
