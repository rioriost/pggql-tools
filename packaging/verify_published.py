# SPDX-License-Identifier: MIT
"""Smoke-test public release downloads on a disposable, native Actions runner."""
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import tarfile
import tempfile
import urllib.request
import zipfile

from release import normalize


def checked_download(base, name, directory, sums):
    path = directory / name
    with urllib.request.urlopen(base + name, timeout=90) as response:
        data = response.read()
    digest = hashlib.sha256(data).hexdigest()
    if [line for line in sums if line.endswith("  " + name)] != [f"{digest}  {name}"]:
        raise ValueError(f"Missing, duplicate or invalid checksum for {name}")
    print(f"Verified {name} {digest}", flush=True)
    path.write_bytes(data)
    return path


def smoke(command, version, platform, commit):
    info = json.loads(subprocess.check_output([*command, "version"]))
    print(*command, info, flush=True)
    if (info["version"] != version or info["platform"] != platform or
            not re.fullmatch("[0-9a-f]{7,40}", info["commit"]) or
            not commit.startswith(info["commit"])):
        raise ValueError("Unexpected version, platform or revision")
    help_text = subprocess.check_output([*command, "--help"], text=True)
    for subcommand in ("plan", "load", "status", "resume", "verify", "publish", "version"):
        if not re.search(rf"^\s+{subcommand}\s", help_text, re.MULTILINE):
            raise ValueError(f"Missing command {subcommand}")


def main(directory):
    tag = os.environ["GITHUB_REF_NAME"]
    version = normalize(tag)
    if tag != "v" + version:
        raise ValueError("Choose a v-prefixed release tag")
    repo = os.environ["GITHUB_REPOSITORY"]
    platform = os.environ["PLATFORM"]
    system, arch = platform.split("/")
    commit = os.environ["GITHUB_SHA"]
    base = f"https://github.com/{repo}/releases/download/{tag}/"
    with urllib.request.urlopen(base + "SHA256SUMS", timeout=60) as response:
        sums = response.read().decode().splitlines()
    windows = system == "windows"
    suffix = "zip" if windows else "tar.gz"
    name = f"pggql-tools_{version}_{system}_{arch}.{suffix}"
    archive = checked_download(base, name, directory, sums)
    binary = directory / ("pggql-tools.exe" if windows else "pggql-tools")
    if windows:
        with zipfile.ZipFile(archive) as package:
            binary.write_bytes(package.read(binary.name))
    else:
        with tarfile.open(archive) as package:
            member = package.getmember("./pggql-tools")
            if not member.isfile() or not member.mode & 0o111:
                raise ValueError("Expected an executable file in the archive")
            binary.write_bytes(package.extractfile(member).read())
            binary.chmod(0o755)
    smoke([str(binary)], version, platform, commit)
    if system == "linux":
        deb_version = version.replace("-", "~", 1)
        deb = checked_download(base, f"pggql-tools_{deb_version}-1_{arch}.deb", directory, sums)
        subprocess.run(["sudo", "dpkg", "-i", str(deb)], check=True)
        smoke(["/usr/local/bin/pggql-tools"], version, platform, commit)
        for registry in ("docker.io", "ghcr.io"):
            image = f"{registry}/{repo.lower()}:{version}"
            subprocess.run(["docker", "pull", image], check=True)
            smoke(["docker", "run", "--rm", image], version, platform, commit)


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as tmp:
        main(Path(tmp))
