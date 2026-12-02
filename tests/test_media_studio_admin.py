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
