import hashlib
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch
import media_studio_lyrics as m


def fixture():
    song = {"songId": "stable-id", "title": "Test song", "artist": "Test artist",
            "language": "English", "sections": [{"id": "V1", "lyrics": ["A test line for import"]}], "arrangement": ["V1"]}
    groups = {k: [] for k in m.LANGUAGES}
    groups["English"] = [song]
    raw = json.dumps({"schemaVersion": 1, "songsByLanguage": groups}).encode()
    manifest = {"manifestVersion": 1, "lyricsSchemaVersion": 1, "release": "test",
                "files": {"master_lyrics.json": {"sizeBytes": len(raw), "sha256": hashlib.sha256(raw).hexdigest(),
                                                "songCount": 1, "languages": {"English": 1}}}}
    return json.dumps(manifest).encode(), raw


class MediaStudioTests(unittest.TestCase):
    def test_import_idempotent_and_bad_hash_preserves_data(self):
        with tempfile.TemporaryDirectory() as directory:
            path = str(Path(directory) / "lyrics.db")
            manifest, raw = fixture()
            self.assertEqual(m.install_import(manifest, raw, path), 1)
            self.assertEqual(m.install_import(manifest, raw, path), 1)
            self.assertEqual(m.database_status(path)["total"], 1)
            self.assertEqual(m.find_duplicates("Test song", path=path)[0]["title_score"], 100)
            self.assertEqual(m.find_duplicates("", "A test line for import", path=path)[0]["lyric_score"], 100)
            with self.assertRaises(ValueError):
                m.install_import(manifest, raw + b" ", path)
            self.assertEqual(m.database_status(path)["total"], 1)

    def test_missing_database_is_read_only(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "lyrics.db"
            self.assertEqual(m.database_status(path)["total"], 0)
            self.assertFalse(path.exists())
