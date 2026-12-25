import io
import os
import tempfile
import unittest
from pathlib import Path
from flask import Flask, session
from software_downloads import register_software_downloads_routes


class _FakeOwner:
    def _require_website_owner(self):
        return None


class SoftwareDownloadsTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        os.environ["DATA_DIR"] = self.tmp.name
        self.app = Flask(__name__, template_folder=str(Path(__file__).resolve().parent.parent / "templates"))
        self.app.secret_key = "test-secret"
        register_software_downloads_routes(self.app, _FakeOwner())
        self.client = self.app.test_client()

    def tearDown(self):
        self.tmp.cleanup()

    def test_chunked_upload_download_and_delete(self):
        with self.client.session_transaction() as sess:
            sess["website_activity_csrf"] = "test-csrf-token"

        payload_a = b"HelloVoicePart1-" * 512
        payload_b = b"HelloVoicePart2-" * 512
        upload_id = "0123456789abcdef0123456789abcdef"

        r1 = self.client.post(
            "/ao-tool/worship-technology/downloads/upload-chunk",
            headers={"X-CSRF-Token": "test-csrf-token"},
            data={"upload_id": upload_id, "chunk_index": "0", "chunk": (io.BytesIO(payload_a), "ggml-base-q5_1.bin")},
            content_type="multipart/form-data",
        )
        self.assertEqual(r1.status_code, 200)
        self.assertTrue(r1.get_json()["ok"])

        r2 = self.client.post(
            "/ao-tool/worship-technology/downloads/upload-chunk",
            headers={"X-CSRF-Token": "test-csrf-token"},
            data={"upload_id": upload_id, "chunk_index": "1", "chunk": (io.BytesIO(payload_b), "ggml-base-q5_1.bin")},
            content_type="multipart/form-data",
        )
        self.assertEqual(r2.status_code, 200)

        fin = self.client.post(
            "/ao-tool/worship-technology/downloads/upload-finish",
            headers={"X-CSRF-Token": "test-csrf-token"},
            json={
                "upload_id": upload_id,
                "category": "media-studio-voice",
                "filename": "ggml-base-q5_1.bin",
                "title": "Light CPU Model",
                "version": "b5907",
                "notes": "Test voice model",
            },
        )
        self.assertEqual(fin.status_code, 200)
        item = fin.get_json()["item"]
        self.assertEqual(item["download_url"], "/downloads/media-studio/voice/ggml-base-q5_1.bin")
        self.assertEqual(item["size_bytes"], len(payload_a) + len(payload_b))

        # Direct download route matches IOWO Live Studio PrimaryAssetBaseUrl
        with self.client.get("/downloads/media-studio/voice/ggml-base-q5_1.bin") as dl:
            self.assertEqual(dl.status_code, 200)
            self.assertEqual(dl.data, payload_a + payload_b)

        # Reject path traversal
        bad = self.client.get("/downloads/media-studio/voice/..%2Fcatalog.json")
        self.assertEqual(bad.status_code, 404)

        # Delete removes file and catalog entry
        d = self.client.post(
            "/ao-tool/worship-technology/downloads/delete",
            headers={"X-CSRF-Token": "test-csrf-token"},
            json={"category": "media-studio-voice", "filename": "ggml-base-q5_1.bin"},
        )
        self.assertEqual(d.status_code, 200)
        self.assertEqual(self.client.get("/downloads/media-studio/voice/ggml-base-q5_1.bin").status_code, 404)


if __name__ == "__main__":
    unittest.main()
