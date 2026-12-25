from __future__ import annotations

import hashlib
import json
import os
import re
import secrets
import shutil
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from flask import Blueprint, abort, jsonify, make_response, render_template, request, send_from_directory, session

SAFE_NAME_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,160}$")
SAFE_UPLOAD_ID_RE = re.compile(r"^[a-f0-9]{16,64}$")

CATEGORIES = {
    "media-studio-voice": {
        "label": "Voice Bible Detection Add-on",
        "subdir": "media-studio/voice",
        "url_prefix": "/downloads/media-studio/voice/",
        "description": "Offline Whisper engines and multilingual models automatically fetched by IOWO Media Studio.",
    },
    "media-studio": {
        "label": "IOWO Media Studio",
        "subdir": "media-studio",
        "url_prefix": "/downloads/media-studio/",
        "description": "Windows installers and packages for IOWO Media Studio.",
    },
    "android": {
        "label": "Android Apps (APK)",
        "subdir": "android",
        "url_prefix": "/downloads/android/",
        "description": "Android APKs for IOWO worship, bible, and utility tools.",
    },
    "other": {
        "label": "Other Software & Tools",
        "subdir": "other",
        "url_prefix": "/downloads/other/",
        "description": "Additional desktop apps, utilities, and ministry tools.",
    },
}

RECOMMENDED_VOICE_FILES = [
    ("whisper-bin-x64.zip", "CPU Voice Engine (Windows x64, ~9 MB)"),
    ("whisper-bin-win-cuda-12.4.0-x64.zip", "NVIDIA RTX CUDA Voice Engine (Windows x64, ~735 MB)"),
    ("ggml-base-q5_1.bin", "Light CPU Model — base-q5_1 (~60 MB)"),
    ("ggml-small-q5_1.bin", "Standard CPU/GPU Model — small-q5_1 (~190 MB)"),
    ("ggml-large-v3-turbo-q5_0.bin", "Best RTX GPU Model — large-v3-turbo-q5_0 (~574 MB)"),
]


def _storage_root() -> Path:
    base = Path(os.getenv("DATA_DIR") or Path(__file__).resolve().parent)
    root = base / "software_downloads"
    root.mkdir(parents=True, exist_ok=True)
    return root


def _catalog_path() -> Path:
    return _storage_root() / "catalog.json"


def _staging_root() -> Path:
    d = _storage_root() / "_staging"
    d.mkdir(parents=True, exist_ok=True)
    return d


def _load_catalog() -> list[dict[str, Any]]:
    path = _catalog_path()
    if not path.exists():
        return []
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
        return data if isinstance(data, list) else []
    except Exception:
        return []


def _save_catalog(items: list[dict[str, Any]]) -> None:
    path = _catalog_path()
    tmp = path.with_suffix(".json.tmp")
    tmp.write_text(json.dumps(items, indent=2, ensure_ascii=False), encoding="utf-8")
    os.replace(tmp, path)


def _valid_filename(name: str) -> str:
    clean = (name or "").strip()
    if not SAFE_NAME_RE.match(clean) or ".." in clean or "/" in clean or "\\" in clean:
        raise ValueError("Use letters, numbers, dots, dashes, or underscores for the filename.")
    return clean


def _category_dir(cat_key: str) -> Path:
    if cat_key not in CATEGORIES:
        raise ValueError("Unsupported category.")
    d = _storage_root() / CATEGORIES[cat_key]["subdir"]
    d.mkdir(parents=True, exist_ok=True)
    return d


def _sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def _format_size(size_bytes: int) -> str:
    if size_bytes >= 1024 * 1024 * 1024:
        return f"{size_bytes / (1024 ** 3):.2f} GB"
    if size_bytes >= 1024 * 1024:
        return f"{size_bytes / (1024 ** 2):.1f} MB"
    if size_bytes >= 1024:
        return f"{size_bytes / 1024:.1f} KB"
    return f"{size_bytes} B"


def _require_csrf() -> None:
    expected = session.get("website_activity_csrf")
    provided = request.headers.get("X-CSRF-Token") or request.form.get("csrf_token") or ""
    if not expected or not secrets.compare_digest(str(expected), str(provided)):
        abort(400, description="Invalid or missing CSRF token.")


def register_software_downloads_routes(app, owner) -> None:
    bp = Blueprint("software_downloads", __name__)

    def _enriched_items() -> list[dict[str, Any]]:
        items = _load_catalog()
        out = []
        for item in items:
            cat_key = item.get("category", "other")
            cat = CATEGORIES.get(cat_key, CATEGORIES["other"])
            file_path = _storage_root() / cat["subdir"] / item.get("filename", "")
            if not file_path.is_file():
                continue
            out.append({
                **item,
                "category_label": cat["label"],
                "download_url": cat["url_prefix"] + item["filename"],
                "size_label": _format_size(int(item.get("size_bytes", file_path.stat().st_size))),
            })
        return out

    @bp.route("/ao-tool/worship-technology/downloads", methods=["GET"])
    def developer_downloads_page():
        owner._require_website_owner()
        if not session.get("website_activity_csrf"):
            session["website_activity_csrf"] = secrets.token_hex(24)
        items = _enriched_items()
        installed_voice = {
            i["filename"] for i in items if i.get("category") == "media-studio-voice"
        }
        resp = make_response(
            render_template(
                "worship_downloads.html",
                technology_app="downloads",
                items=items,
                categories=CATEGORIES,
                recommended_voice=RECOMMENDED_VOICE_FILES,
                installed_voice=installed_voice,
                csrf=session["website_activity_csrf"],
            )
        )
        resp.headers["Cache-Control"] = "private, no-store"
        resp.headers["X-Robots-Tag"] = "noindex, nofollow"
        return resp

    @bp.route("/ao-tool/worship-technology/downloads/upload-chunk", methods=["POST"])
    def upload_chunk():
        owner._require_website_owner()
        _require_csrf()
        upload_id = (request.form.get("upload_id") or "").strip()
        if not SAFE_UPLOAD_ID_RE.match(upload_id):
            return jsonify({"ok": False, "error": "Invalid upload_id."}), 400
        try:
            chunk_index = int(request.form.get("chunk_index", "0"))
        except ValueError:
            return jsonify({"ok": False, "error": "Invalid chunk index."}), 400
        if chunk_index < 0 or chunk_index > 10000:
            return jsonify({"ok": False, "error": "Chunk index out of range."}), 400

        blob = request.files.get("chunk")
        if blob is None:
            return jsonify({"ok": False, "error": "Missing chunk data."}), 400

        part_path = _staging_root() / f"{upload_id}.part"
        mode = "wb" if chunk_index == 0 else "ab"
        with part_path.open(mode) as f:
            shutil.copyfileobj(blob.stream, f, length=1024 * 1024)
        return jsonify({"ok": True, "received_bytes": part_path.stat().st_size})

    @bp.route("/ao-tool/worship-technology/downloads/upload-finish", methods=["POST"])
    def upload_finish():
        owner._require_website_owner()
        _require_csrf()
        data = request.get_json(silent=True) or {}
        upload_id = str(data.get("upload_id") or "").strip()
        if not SAFE_UPLOAD_ID_RE.match(upload_id):
            return jsonify({"ok": False, "error": "Invalid upload_id."}), 400
        try:
            cat_key = str(data.get("category") or "other").strip()
            filename = _valid_filename(str(data.get("filename") or ""))
            dest_dir = _category_dir(cat_key)
        except ValueError as exc:
            return jsonify({"ok": False, "error": str(exc)}), 400

        part_path = _staging_root() / f"{upload_id}.part"
        if not part_path.is_file():
            return jsonify({"ok": False, "error": "Uploaded file staging data not found."}), 404

        dest_path = dest_dir / filename
        os.replace(part_path, dest_path)

        size_bytes = dest_path.stat().st_size
        sha256 = _sha256_file(dest_path)
        title = str(data.get("title") or filename).strip()[:140] or filename
        version = str(data.get("version") or "").strip()[:40]
        notes = str(data.get("notes") or "").strip()[:500]
        now_iso = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC")

        items = [
            i for i in _load_catalog()
            if not (i.get("category") == cat_key and i.get("filename") == filename)
        ]
        record = {
            "id": secrets.token_hex(8),
            "category": cat_key,
            "filename": filename,
            "title": title,
            "version": version,
            "notes": notes,
            "size_bytes": size_bytes,
            "sha256": sha256,
            "uploaded_at": now_iso,
        }
        items.insert(0, record)
        _save_catalog(items)

        return jsonify({
            "ok": True,
            "item": {
                **record,
                "download_url": CATEGORIES[cat_key]["url_prefix"] + filename,
                "size_label": _format_size(size_bytes),
            },
        })

    @bp.route("/ao-tool/worship-technology/downloads/delete", methods=["POST"])
    def delete_download():
        owner._require_website_owner()
        _require_csrf()
        data = request.get_json(silent=True) or request.form
        cat_key = str(data.get("category") or "").strip()
        filename = str(data.get("filename") or "").strip()
        try:
            filename = _valid_filename(filename)
            dest_dir = _category_dir(cat_key)
        except ValueError as exc:
            return jsonify({"ok": False, "error": str(exc)}), 400

        target = dest_dir / filename
        if target.is_file():
            target.unlink()
        items = [
            i for i in _load_catalog()
            if not (i.get("category") == cat_key and i.get("filename") == filename)
        ]
        _save_catalog(items)
        return jsonify({"ok": True})

    # Public download routes (supports HTTP Range/resume via conditional=True)
    @bp.route("/downloads/media-studio/voice/<filename>", methods=["GET"])
    def download_voice_asset(filename: str):
        try:
            clean = _valid_filename(filename)
        except ValueError:
            abort(404)
        folder = _category_dir("media-studio-voice")
        if not (folder / clean).is_file():
            abort(404)
        return send_from_directory(folder, clean, as_attachment=True, conditional=True)

    @bp.route("/downloads/<cat_slug>/<filename>", methods=["GET"])
    def download_software_asset(cat_slug: str, filename: str):
        try:
            clean = _valid_filename(filename)
        except ValueError:
            abort(404)
        cat_key = cat_slug if cat_slug in CATEGORIES and cat_slug != "media-studio-voice" else None
        if not cat_key:
            abort(404)
        folder = _category_dir(cat_key)
        if not (folder / clean).is_file():
            abort(404)
        return send_from_directory(folder, clean, as_attachment=True, conditional=True)

    @bp.route("/downloads", methods=["GET"])
    def public_downloads_page():
        items = _enriched_items()
        grouped = []
        for key, meta in CATEGORIES.items():
            cat_items = [i for i in items if i.get("category") == key]
            if cat_items:
                grouped.append({"key": key, "label": meta["label"], "description": meta["description"], "items": cat_items})
        return render_template("public_downloads.html", grouped=grouped)

    app.register_blueprint(bp)
    app.view_functions["software_downloads_developer_page"] = developer_downloads_page
