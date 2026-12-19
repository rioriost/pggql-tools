# SPDX-License-Identifier: MIT
"""Resolve one version for the archives, Git tag and container images."""
import os
from pathlib import Path
import re
import subprocess


# Git tags must also work as Docker and Debian versions. In particular, '+'
# build metadata cannot be represented verbatim in a Docker tag.
NUMBER = r"(?:0|[1-9][0-9]*)"
IDENT = rf"(?:{NUMBER}|[0-9]*[a-zA-Z-][0-9a-zA-Z-]*)"
VERSION = re.compile(rf"{NUMBER}\.{NUMBER}\.{NUMBER}(?:-{IDENT}(?:\.{IDENT})*)?")


def normalize(value):
    version = re.sub(r"^(?:pggql-tools-|pggql-|v)", "", value)
    if not VERSION.fullmatch(version) or len(version) > 127:
        raise ValueError("expected a release version such as 1.2.3 or 1.2.3-rc.1")
    return version


def resolve(env, changelog):
    ref = env["GITHUB_REF"]
    tag = ref.removeprefix("refs/tags/") if ref.startswith("refs/tags/") else ""
    value = env.get("INPUT_VERSION") or tag
    publish = env.get("PUBLISH") == "true" or (env["GITHUB_EVENT_NAME"] == "push" and bool(tag))
    if not value:
        match = re.search(r"^## \[([0-9][^\]]*)\]", changelog, re.MULTILINE)
        if not match:
            raise ValueError("no version supplied or found in CHANGELOG.md")
        value = match[1]
    version = normalize(value)
    if tag and normalize(tag) != version:
        raise ValueError("requested version conflicts with the checked out tag")
    return version, publish


def image_tags(version, publish):
    tags = [version, "v" + version]
    if not publish:
        return []
    existing = subprocess.check_output(["git", "tag", "--list"], text=True).splitlines()
    for tag in ("v" + version, "pggql-tools-" + version, version):
        if tag in existing:
            commit = subprocess.check_output(["git", "rev-parse", f"refs/tags/{tag}^{{commit}}"], text=True)
            if commit != subprocess.check_output(["git", "rev-parse", "HEAD"], text=True):
                raise ValueError(f"tag {tag} already points to another commit")
    if "-" not in version:
        # Rebuilding an old release or a preview must not move latest backwards.
        current = tuple(map(int, version.split(".")))
        for tag in existing:
            candidate = tag.removeprefix("pggql-tools-").removeprefix("v")
            if VERSION.fullmatch(candidate) and "-" not in candidate:
                if tuple(map(int, candidate.split("."))) > current:
                    return tags
        tags.append("latest")
    return tags


if __name__ == "__main__":
    version, publish = resolve(os.environ, Path("CHANGELOG.md").read_text())
    tags = image_tags(version, publish)
    with open(os.environ["GITHUB_OUTPUT"], "a") as output:
        print(f"version={version}", file=output)
        print(f"tag_name=v{version}", file=output)
        print(f"is_prerelease={str('-' in version).lower()}", file=output)
        print(f"publish={str(publish).lower()}", file=output)
        print(f"image_tags={' '.join(tags)}", file=output)
