import json
import sqlite3
import tempfile
import unittest
from pathlib import Path
from test_media_studio_lyrics import fixture
import media_studio_lyrics as lyrics
import media_studio_maintenance as m


class MaintenanceTests(unittest.TestCase):
    def test_backup_and_recovery_never_modify_live_databases(self):
        with tempfile.TemporaryDirectory() as d:
            root=Path(d)
            source=root/"source.db"
            lyrics.install_import(*fixture(),str(source))
            account=root/"accounts.db"
            with sqlite3.connect(account) as db:
                db.executescript("CREATE TABLE devices(revoked INTEGER); INSERT INTO devices VALUES(0); CREATE TABLE setlists(id TEXT); CREATE TABLE attempts(id TEXT);")
            folder=root/"backups"
            result=m.create_backup(folder,{m.NAMES[0]:source,m.NAMES[1]:account},offsite=False)
            recovery=root/"recovered"
            m.stage_recovery(folder/result["name"],recovery)
            with sqlite3.connect(recovery/m.NAMES[0]) as db:
                self.assertEqual(db.execute("SELECT count(*) FROM media_songs").fetchone()[0],1)
            with sqlite3.connect(recovery/m.NAMES[1]) as db:
                self.assertEqual(db.execute("SELECT revoked FROM devices").fetchone()[0],1)
            with sqlite3.connect(account) as db:
                self.assertEqual(db.execute("SELECT revoked FROM devices").fetchone()[0],0)
            with self.assertRaises(FileExistsError):
                m.stage_recovery(folder/result["name"],recovery)

    def test_update_metadata_requires_valid_asset_and_new_version(self):
        with tempfile.TemporaryDirectory() as d:
            path=Path(d)/"release.json"
            self.assertIsNone(m.latest_release(path))
            release={"version":"1.2.3","url":"https://github.com/Pijeme/IOWO-Media-Studio/releases/download/v1.2.3/installer.exe","sha256":"a"*64,"notes":"Test"}
            self.assertEqual(m.publish_release(release,path)["version"],"1.2.3")
            self.assertTrue(m.latest_release(path)["require_signature"])
            with self.assertRaises(ValueError):
                m.publish_release(release,path)
            with self.assertRaises(ValueError):
                m.validate_release(dict(release,url="https://example.org/installer.exe"))
