import sqlite3
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch
from flask import Flask
from media_studio_api import register_media_studio_routes, PREFIX


class MediaStudioApiTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.db = sqlite3.connect(":memory:")
        self.addCleanup(self.db.close)
        self.db.row_factory = sqlite3.Row
        self.db.execute("CREATE TABLE sheet_accounts_cache(username,password,name,position,sex,age)")
        self.db.executemany("INSERT INTO sheet_accounts_cache VALUES (?,?,?,?,?,?)", [
            ("first","password","First","Pastor","01","1"),
            ("second","password","Second","Pastor","02","1"),
            ("overseer","password","Overseer","Area Overseer",None,"1"),
            ("aoalias","password","AO","AO",None,"1"),
            ("noarea","password","No Area","Area Overseer",None,None),
            ("member","password","Member","Member","03","1")])
        from test_media_studio_lyrics import fixture
        import media_studio_lyrics
        self.lyrics_path=str(Path(self.tmp.name)/"lyrics.db")
        media_studio_lyrics.install_import(*fixture(),self.lyrics_path)
        p=patch.object(media_studio_lyrics,"database_path",return_value=self.lyrics_path)
        p.start()
        self.addCleanup(p.stop)
        self.app = Flask(__name__)
        self.app.config.update(TESTING=True, SECRET_KEY="test-secret",
                               MEDIA_STUDIO_AUTH_DATABASE=str(Path(self.tmp.name)/"accounts.db"))
        register_media_studio_routes(self.app, self)
        self.client = self.app.test_client()

    def get_db(self):
        return self.db

    def sync_from_sheets_if_needed(self):
        return {}

    def post(self, path, payload=None, token=None):
        return self.client.post(PREFIX+path, json=payload if payload is not None else {},
                                headers={"Authorization":"Bearer "+token} if token else {})

    def activate(self, user="first"):
        response = self.post("/activate", {"username":user,"password":"password","device_name":"Laptop"})
        self.assertEqual(response.status_code, 200)
        return response.get_json()

    def test_diagnostics_request_contract_and_storage(self):
        import media_studio_api as api
        response = self.client.get(PREFIX + "/diagnostics")
        self.assertEqual(response.status_code, 415)
        self.assertEqual(response.get_json()["error"], "Use a JSON POST request.")
        self.assertEqual(self.post("/diagnostics", {"kind": "invalid"}).status_code, 400)
        response = self.post("/diagnostics", {"kind": "song", "stats": {"chunks": 2, "avg_ms": 120}})
        self.assertEqual(response.status_code, 200)
        diag_id = response.get_json()["id"]
        stats, rows = api.diagnostics_list(self.app)
        self.assertEqual(stats, {"total": 1, "song": 1, "sermon": 0, "avg_ms": 120})
        self.assertEqual(rows[0]["id"], diag_id)
        self.assertEqual(api.diagnostic_get(diag_id, self.app)["payload"]["stats"]["chunks"], 2)
        self.assertTrue(api.diagnostic_delete(diag_id, self.app))
        self.assertIsNone(api.diagnostic_get(diag_id, self.app))

    def test_scope_revocation_and_password_change(self):
        self.assertEqual(self.post("/devices").status_code, 401)
        self.assertEqual(self.post("/activate", {"username":"member","password":"password","device_name":"PC"}).status_code, 401)
        first, other = self.activate(), self.activate("second")
        second = self.activate()
        self.assertEqual(len(self.post("/devices", token=first["token"]).get_json()["devices"]),2)
        self.post("/deactivate", {"device_id":other["device_id"]}, first["token"])
        self.assertEqual(self.post("/devices", token=other["token"]).status_code,200)
        self.post("/deactivate", {"device_id":second["device_id"]}, first["token"])
        self.assertEqual(self.post("/devices", token=second["token"]).status_code,401)
        self.assertEqual(self.post("/lyrics/download", token=first["token"]).status_code,400)
        self.db.execute("UPDATE sheet_accounts_cache SET password='changed' WHERE username='first'")
        self.assertEqual(self.post("/devices", token=first["token"]).status_code,401)

    def test_versioned_setlists_and_isolation(self):
        token = self.activate()["token"]
        second = self.activate()["token"]
        other = self.activate("second")["token"]
        payload = {"id":"test", "base_version":0,"mutation_id":"m1","setlist":{"name":"Sunday","items":["song1"]}}
        saved = self.post("/setlists/save", payload, token)
        self.assertEqual(saved.status_code,200)
        self.assertEqual(self.post("/setlists/save", payload, token).get_json()["setlist"]["version"],1)
        self.assertEqual(self.post("/setlists/list", token=other).get_json()["setlists"],[])
        self.assertEqual(len(self.post("/setlists/list", token=second).get_json()["setlists"]),1)
        stale = dict(payload, mutation_id="m2")
        self.assertEqual(self.post("/setlists/save", stale, second).status_code,409)
        deleted = self.post("/setlists/save", {"id":"test","base_version":1,"mutation_id":"m3","deleted":True},second)
        self.assertTrue(deleted.get_json()["setlist"]["deleted"])

    def test_area_overseer_activation_and_scope(self):
        import hashlib
        import json
        first = self.activate()
        self.assertEqual(first["profile"]["account_id"], hashlib.sha256(json.dumps(["first", "01"], ensure_ascii=False).encode()).hexdigest())
        ao = self.activate("overseer")
        alias = self.activate("aoalias")
        self.assertEqual(ao["profile"]["church_id"], "area:1")
        self.assertEqual(self.post("/status", token=ao["token"]).status_code, 200)
        self.assertEqual(self.post("/lyrics/manifest", token=alias["token"]).status_code, 200)
        self.assertEqual(self.post("/activate", {"username":"overseer","password":"wrong","device_name":"PC"}).status_code, 401)
        self.assertEqual(self.post("/activate", {"username":"noarea","password":"password","device_name":"PC"}).status_code, 401)
        self.assertEqual(self.post("/activate", {"username":"member","password":"password","device_name":"PC"}).status_code, 401)
        payload = {"id":"test", "base_version":0,"mutation_id":"ao1","setlist":{"name":"AO set","items":[]}}
        self.assertEqual(self.post("/setlists/save", payload, ao["token"]).status_code, 200)
        self.assertEqual(self.post("/setlists/list", token=first["token"]).get_json()["setlists"], [])
        self.assertEqual(self.post("/setlists/list", token=alias["token"]).get_json()["setlists"], [])
        self.db.execute("UPDATE sheet_accounts_cache SET position='  aO  ' WHERE username='overseer'")
        self.assertEqual(self.post("/status", token=ao["token"]).status_code, 200)
        self.db.execute("UPDATE sheet_accounts_cache SET age='2' WHERE username='aoalias'")
        self.assertEqual(self.post("/status", token=alias["token"]).status_code, 401)
        self.db.execute("UPDATE sheet_accounts_cache SET position='Member' WHERE username='overseer'")
        self.assertEqual(self.post("/status", token=ao["token"]).status_code, 401)


    def test_lyrics_sync_auth_language_revision_and_pause(self):
        import media_studio_admin as admin
        import media_studio_sync as sync
        self.assertEqual(self.post("/lyrics/manifest").status_code,401)
        token=self.activate()["token"]
        manifest=self.post("/lyrics/manifest",{"languages":["English"]},token).get_json()
        self.assertEqual(manifest["counts"],{"English":1})
        self.assertEqual(len(manifest["songs"]),1)
        ref=manifest["songs"][0]
        body={"languages":["English"],"songs":[ref]}
        result=self.post("/lyrics/download",body,token)
        self.assertEqual(result.status_code,200)
        self.assertEqual(result.get_json()["songs"][0]["song"]["songId"],"stable-id")
        self.assertEqual(self.post("/lyrics/manifest",{"languages":["Cebuano"]},token).get_json()["songs"],[])
        self.assertEqual(self.post("/lyrics/download",{"languages":["Cebuano"],"songs":[ref]},token).status_code,409)
        with admin.connect(self.lyrics_path) as db:
            db.execute("BEGIN IMMEDIATE")
            old=admin.get(db,"stable-id")
            value=dict(old,title="Updated",sections=[{"id":"V1","type":"verse","label":"Verse 1","lyrics":["Test"]}])
            admin.save(db,value,"stable-id",admin.revision(old))
        self.assertEqual(self.post("/lyrics/download",body,token).status_code,409)
        latest=self.post("/lyrics/manifest",{"languages":["English"]},token).get_json()
        self.assertNotEqual(latest["catalog_revision"],manifest["catalog_revision"])
        with admin.connect(self.lyrics_path) as db:
            db.execute("BEGIN IMMEDIATE")
            sync.set_sharing(db,False)
        self.assertEqual(self.post("/lyrics/manifest",token=token).status_code,403)
        self.assertEqual(self.post("/lyrics/download",body,token).status_code,403)
        self.assertFalse(self.post("/status",token=token).get_json()["library"]["distribution_enabled"])

