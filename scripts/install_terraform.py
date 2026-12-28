"""Install the CI-pinned Terraform binary under the user's persistent home directory."""
from __future__ import annotations

import argparse
import hashlib
import io
import os
import platform
import urllib.request
import uuid
import zipfile
from pathlib import Path

VERSION = "1.17.3"


def download(url):
    with urllib.request.urlopen(url, timeout=60) as response:
        return response.read()


def install(directory=None):
    operating_system = {"Linux": "linux", "Darwin": "darwin", "Windows": "windows"}.get(platform.system())
    architecture = {"x86_64": "amd64", "amd64": "amd64", "aarch64": "arm64", "arm64": "arm64"}.get(platform.machine().lower())
    if not operating_system or not architecture:
        raise SystemExit(f"Unsupported platform: {platform.system()} {platform.machine()}")
    archive_name = f"terraform_{VERSION}_{operating_system}_{architecture}.zip"
    base = f"https://releases.hashicorp.com/terraform/{VERSION}/"
    sums = download(base + f"terraform_{VERSION}_SHA256SUMS").decode("utf-8")
    expected = next((line.split()[0] for line in sums.splitlines()
                     if len(line.split()) == 2 and line.split()[1].lstrip("*") == archive_name), None)
    if not expected:
        raise SystemExit("The release checksum list does not include this platform.")
    archive = download(base + archive_name)
    if hashlib.sha256(archive).hexdigest() != expected:
        raise SystemExit("Terraform checksum mismatch; installation stopped.")
    filename = "terraform.exe" if operating_system == "windows" else "terraform"
    with zipfile.ZipFile(io.BytesIO(archive)) as package:
        binary = package.read(filename)
    destination = Path(directory).expanduser() if directory else Path.home() / ".local/bin"
    destination.mkdir(parents=True, exist_ok=True)
    temporary = destination / ("terraform-" + uuid.uuid4().hex + ".tmp")
    temporary.write_bytes(binary)
    temporary.chmod(0o755)
    target = destination / filename
    os.replace(temporary, target)
    print(f"Installed checksum-verified Terraform {VERSION}: {target}")
    print("scripts/manage.py discovers this binary automatically; no shell restart is needed.")
    return target


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--directory", help="Override installation directory (default: ~/.local/bin)")
    install(parser.parse_args().directory)
