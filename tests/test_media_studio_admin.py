import json
import tempfile
import unittest
from pathlib import Path
from test_media_studio_lyrics import fixture
import media_studio_admin as a
import media_studio_lyrics as m


class AdminTests(unittest.TestCase):
    def test_refresh_preserves_edit_and_review(self):
        with tempfile.TemporaryDirectory() as d:
            path=str(Path(d)/"lyrics.db")
            manifest,raw=fixture()
            m.install_import(manifest,raw,path)
            value={"title":"Edited","artist":"Test","language":"English","sections":[{"id":"V1","type":"verse","label":"Verse 1","lyrics":["Original test text"]}],"arrangement":["V1"]}
            with a.connect(path) as db:
                db.execute("BEGIN IMMEDIATE")
                old=a.get(db,"stable-id")
                a.save(db,value,"stable-id",a.revision(old))
            sub=a.submit("account","user","request1",value,path)
            self.assertEqual(a.submit("account","user","request1",value,path),sub)
            self.assertIsNone(a.submission_status("other",sub["submission_id"],path))
            with a.connect(path) as db:
                db.execute("BEGIN IMMEDIATE")
                new=a.review(db,sub["submission_id"],"approve")
            m.install_import(manifest,raw,path)
            with a.connect(path) as db:
                self.assertEqual(a.get(db,"stable-id")["title"],"Edited")
                self.assertIsNotNone(a.get(db,new))
                self.assertEqual(db.execute("SELECT count(*) FROM media_song_history").fetchone()[0],2)
            self.assertEqual(a.submission_status("account",sub["submission_id"],path)["state"],"approved")

    def test_auto_queue_and_push_all_databases(self):
        import media_studio_sync as sync
        with tempfile.TemporaryDirectory() as d:
            path=str(Path(d)/"lyrics.db")
            manifest,raw=fixture()
            m.install_import(manifest,raw,path)
            with a.connect(path) as db:
                existing=a.get(db,"stable-id")
            # Identical song is skipped from review queue.
            same=a.auto_queue_submission("acc1","church1","stable-id",existing,path)
            self.assertFalse(same["queued"])
            self.assertEqual(same["state"],"identical")
            # Modified song is queued for side-by-side review, and duplicate upload is deduplicated.
            edited=dict(existing,sections=[{"id":"V1","type":"verse","label":"Verse 1","lyrics":["Updated chorus line"]}],arrangement=["V1"])
            queued=a.auto_queue_submission("acc1","church1","stable-id",edited,path)
            self.assertTrue(queued["queued"])
            self.assertEqual(queued["state"],"pending")
            again=a.auto_queue_submission("acc1","church1","stable-id",edited,path)
            self.assertFalse(again["queued"])
            self.assertEqual(again["submission_id"],queued["submission_id"])
            # Retaining new lyrics overwrites Master DB and marks unpublished changes.
            with a.connect(path) as db:
                db.execute("BEGIN IMMEDIATE")
                a.review(db,queued["submission_id"],"replace","stable-id",a.revision(existing))
                status_before=a.publish_status(db)
                self.assertTrue(status_before["has_unpublished_changes"])
                pushed=a.push_all_databases(db)
                self.assertEqual(pushed["push_version"],1)
                self.assertFalse(pushed["has_unpublished_changes"])
                self.assertEqual(pushed["published_count"],status_before["current_count"])
            man=sync.manifest(["English"],path)
            self.assertEqual(man["push_version"],1)
            self.assertTrue(bool(man["published_at"]))
            # Desktop songs with spaces/parentheses in section IDs (e.g. "Verse 1", "Chorus (2)") normalize cleanly.
            desktop_song={"title":"Pagkatam-is","artist":"","language":"Cebuano","sections":[{"id":"Verse 1","type":"verse","label":"Verse 1","lyrics":["Pagkatam-is sa imong saad"]},{"id":"Chorus (2)","type":"chorus","label":"Chorus","lyrics":["Musayaw, Musayaw"]}],"arrangement":["Verse 1","Chorus (2)"]}
            q2=a.auto_queue_submission("acc1","church1","song-desktop-1",desktop_song,path)
            self.assertTrue(q2["queued"])
            self.assertEqual(q2["state"],"pending")
            # Deleting a song removes it from Master DB and stays deleted across Drive refreshes.
            with a.connect(path) as db:
                db.execute("BEGIN IMMEDIATE")
                a.delete_song(db,"stable-id")
                self.assertIsNone(a.get(db,"stable-id"))
            m.install_import(manifest,raw,path)
            with a.connect(path) as db:
                self.assertIsNone(a.get(db,"stable-id"))
            # Bulk approve selected + Drive backup export package validation.
            s1=a.auto_queue_submission("acc2","church2","bulk-1",{"title":"Bulk Song 1","artist":"A","language":"Cebuano","sections":[{"id":"Verse 1","type":"verse","label":"Verse 1","lyrics":["Line one"]}],"arrangement":["Verse 1"]},path)
            s2=a.auto_queue_submission("acc2","church2","bulk-2",{"title":"Bulk Song 2","artist":"B","language":"Tagalog","sections":[{"id":"Chorus 1","type":"chorus","label":"Chorus","lyrics":["Line two"]}],"arrangement":["Chorus 1"]},path)
            with a.connect(path) as db:
                db.execute("BEGIN IMMEDIATE")
                approved,skipped=a.review_bulk(db,[s1["submission_id"],s2["submission_id"]],"approve")
                self.assertEqual(approved,2)
                self.assertEqual(skipped,0)
                pkg=a.export_master_package(db)
                self.assertEqual(pkg["song_count"],2)
                self.assertEqual(pkg["counts"]["Cebuano"],1)
                self.assertEqual(pkg["counts"]["Tagalog"],1)
