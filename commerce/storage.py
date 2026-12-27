"""Generation-aware object storage. A marker is the only publication boundary."""
from __future__ import annotations

import json
import os
import time
from pathlib import Path
from urllib.parse import quote, unquote
from .core import canonical, digest


class Conflict(RuntimeError):
    pass


class LocalStore:
    def __init__(self, root: str):
        self.root = Path(root).resolve()
        if os.name == "nt" and not str(self.root).startswith("\\\\?\\"):
            self.root = Path("\\\\?\\" + str(self.root))
        self.root.mkdir(parents=True, exist_ok=True)

    def path(self, key):
        if key.startswith(("/", "\\")) or "\\" in key or ".." in key.split("/"):
            raise ValueError("object key escapes storage root")
        path = self.root.joinpath(*(quote(part, safe="=._-") for part in key.split("/"))).resolve()
        if not path.is_relative_to(self.root):
            raise ValueError("object key escapes storage root")
        return path

    def put(self, key: str, data: bytes, create_only=False):
        path = self.path(key)
        path.parent.mkdir(parents=True, exist_ok=True)
        if create_only:
            try:
                with path.open("xb") as stream:
                    stream.write(data)
            except FileExistsError as exc:
                raise Conflict(key) from exc
        else:
            import uuid
            if path.exists() and path.read_bytes() == data:
                return
            temporary = path.with_name(uuid.uuid4().hex + ".tmp")
            temporary.write_bytes(data)
            # OneDrive and antivirus scanners briefly hold Windows handles without
            # delete sharing. Keep the atomic replacement and bound the wait.
            for attempt in range(7):
                try:
                    temporary.replace(path)
                    break
                except PermissionError:
                    if os.name != "nt" or attempt == 6:
                        raise
                    time.sleep(.025 * 2**attempt)

    def get(self, key: str) -> bytes:
        return self.path(key).read_bytes()

    def exists(self, key):
        return self.path(key).is_file()

    def list(self, prefix=""):
        return sorted(unquote(str(p.relative_to(self.root)).replace("\\", "/")) for p in self.root.rglob("*")
                      if p.is_file() and unquote(str(p.relative_to(self.root)).replace("\\", "/")).startswith(prefix))

    def delete(self, key):
        self.path(key).unlink(missing_ok=True)


class GCSStore:
    def __init__(self, bucket: str):
        from google.cloud import storage
        self.bucket = storage.Client().bucket(bucket)

    def put(self, key, data, create_only=False):
        from google.api_core.exceptions import PreconditionFailed
        try:
            self.bucket.blob(key).upload_from_string(data, if_generation_match=0 if create_only else None)
        except PreconditionFailed as exc:
            raise Conflict(key) from exc

    def get(self, key):
        from google.api_core.exceptions import NotFound
        try:
            return self.bucket.blob(key).download_as_bytes()
        except NotFound as exc:
            raise FileNotFoundError(key) from exc

    def exists(self, key):
        return self.bucket.blob(key).exists()

    def list(self, prefix=""):
        return [blob.name for blob in self.bucket.list_blobs(prefix=prefix)]

    def delete(self, key):
        self.bucket.blob(key).delete()


def store(layer="raw"):
    if os.getenv("LOCAL_ROOT"):
        return LocalStore(str(Path(os.environ["LOCAL_ROOT"]) / layer))
    return GCSStore(os.environ[f"{layer.upper()}_BUCKET"])


def read_json(storage, key):
    return json.loads(storage.get(key))


def publish(storage, prefix: str, objects: list[dict], metadata: dict):
    for obj in objects:
        if digest(storage.get(obj["key"])) != obj["sha256"]:
            raise ValueError(f"checksum mismatch: {obj['key']}")
    manifest = {**metadata, "objects": objects}
    manifest_bytes = canonical(manifest)
    storage.put(prefix + "/manifest.json", manifest_bytes, create_only=True)
    storage.put(prefix + "/_SUCCESS", canonical({"manifest_sha256": digest(manifest_bytes),
                "row_count": metadata.get("row_count", sum(obj.get("rows", 0) for obj in objects))}), create_only=True)
    return manifest


def committed(storage, prefix, verify_objects=True):
    if not storage.exists(prefix + "/_SUCCESS"):
        return None
    data = storage.get(prefix + "/manifest.json")
    if digest(data) != read_json(storage, prefix + "/_SUCCESS")["manifest_sha256"]:
        raise ValueError("manifest checksum mismatch")
    manifest = json.loads(data)
    for obj in manifest["objects"] if verify_objects else []:
        if digest(storage.get(obj["key"])) != obj["sha256"]:
            raise ValueError(f"checksum mismatch: {obj['key']}")
    return manifest
