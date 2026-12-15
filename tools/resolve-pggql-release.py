#!/usr/bin/env python3
# SPDX-License-Identifier: MIT

"""Resolve latest upstream rioriost/pggql release and check pggql-tools release/publish status."""

from __future__ import annotations

import argparse
import json
import os
import re
import sys
import urllib.error
import urllib.parse
import urllib.request


DEFAULT_PGGQL_VERSION = "1.0.0"


def semver_sort_key(version: str) -> tuple[int, int, int, int, tuple[tuple[int, int | str], ...]]:
    core, _, pre = version.partition("-")
    parts = core.split(".")
    nums: list[int] = []
    for i in range(3):
        try:
            nums.append(int(parts[i]) if i < len(parts) else 0)
        except ValueError:
            nums.append(0)
    if not pre:
        return (nums[0], nums[1], nums[2], 1, ())
    pre_tokens: list[tuple[int, int | str]] = []
    for tok in re.split(r"[.-]", pre):
        if tok.isdigit():
            pre_tokens.append((0, int(tok)))
        else:
            pre_tokens.append((1, tok.lower()))
    return (nums[0], nums[1], nums[2], 0, tuple(pre_tokens))


def fetch_json(
    url: str,
    timeout: float = 15.0,
    github_token: str = "",
) -> object | None:
    headers = {
        "Accept": "application/vnd.github+json, application/json",
        "User-Agent": "pggql-tools-ci/1.0",
    }
    if github_token and "api.github.com" in url:
        headers["Authorization"] = f"Bearer {github_token}"
    req = urllib.request.Request(url, headers=headers)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return json.loads(resp.read().decode("utf-8"))
    except (urllib.error.URLError, TimeoutError, ValueError, OSError):
        return None


def normalize_version(raw: str) -> str:
    cleaned = raw.strip()
    if cleaned.startswith("refs/tags/"):
        cleaned = cleaned[len("refs/tags/") :]
    if cleaned.startswith("pggql-tools-"):
        cleaned = cleaned[len("pggql-tools-") :]
    elif cleaned.startswith("pggql-"):
        cleaned = cleaned[len("pggql-") :]
    elif cleaned.startswith("v") and len(cleaned) > 1 and cleaned[1].isdigit():
        cleaned = cleaned[1:]
    return cleaned


def is_prerelease_version(version: str) -> bool:
    return bool(re.search(r"-(rc|alpha|beta|dev|pre)", version, re.IGNORECASE))


def resolve_latest_pggql_release(
    upstream_repo: str,
    override_version: str = "",
    github_token: str = "",
) -> tuple[str, str, bool]:
    if override_version.strip():
        ver = normalize_version(override_version)
        tag = override_version.strip()
        if not tag.startswith("pggql-") and not tag.startswith("v"):
            tag = f"pggql-{ver}"
        return ver, tag, is_prerelease_version(ver)

    releases_url = f"https://api.github.com/repos/{upstream_repo}/releases?per_page=20"
    releases = fetch_json(releases_url, github_token=github_token)
    if isinstance(releases, list):
        candidates: list[tuple[str, str, bool]] = []
        for rel in releases:
            if not isinstance(rel, dict):
                continue
            if rel.get("draft"):
                continue
            tag_name = str(rel.get("tag_name") or "").strip()
            if not tag_name:
                continue
            ver = normalize_version(tag_name)
            if ver and ver[0].isdigit():
                prerelease = bool(rel.get("prerelease")) or is_prerelease_version(ver)
                candidates.append((ver, tag_name, prerelease))
        if candidates:
            candidates.sort(key=lambda item: semver_sort_key(item[0]), reverse=True)
            return candidates[0]

    tags_url = f"https://api.github.com/repos/{upstream_repo}/tags?per_page=20"
    tags = fetch_json(tags_url, github_token=github_token)
    if isinstance(tags, list):
        tag_candidates: list[tuple[str, str, bool]] = []
        for item in tags:
            if not isinstance(item, dict):
                continue
            tag_name = str(item.get("name") or "").strip()
            ver = normalize_version(tag_name)
            if ver and ver[0].isdigit():
                tag_candidates.append((ver, tag_name, is_prerelease_version(ver)))
        if tag_candidates:
            tag_candidates.sort(key=lambda item: semver_sort_key(item[0]), reverse=True)
            return tag_candidates[0]

    return (
        DEFAULT_PGGQL_VERSION,
        f"pggql-{DEFAULT_PGGQL_VERSION}",
        is_prerelease_version(DEFAULT_PGGQL_VERSION),
    )


def check_github_release_exists(
    tools_repo: str,
    version: str,
    github_token: str = "",
) -> bool:
    for candidate_tag in (f"v{version}", f"pggql-tools-{version}", version):
        encoded = urllib.parse.quote(candidate_tag, safe="")
        url = f"https://api.github.com/repos/{tools_repo}/releases/tags/{encoded}"
        data = fetch_json(url, github_token=github_token)
        if isinstance(data, dict) and data.get("id") and not data.get("draft"):
            return True
    return False


def check_dockerhub_tag_exists(dockerhub_repo: str, tag: str) -> bool:
    encoded = urllib.parse.quote(tag, safe="")
    url = f"https://hub.docker.com/v2/repositories/{dockerhub_repo}/tags/{encoded}"
    data = fetch_json(url)
    return isinstance(data, dict) and bool(data.get("name"))


def resolve_pggql_runtime_image(
    pggql_dockerhub_repo: str,
    pggql_version: str,
    pg_major: int,
) -> tuple[str, bool]:
    candidates = [
        f"{pggql_version}-pg{pg_major}",
        f"pg{pg_major}",
    ]
    for tag in candidates:
        if check_dockerhub_tag_exists(pggql_dockerhub_repo, tag):
            return f"docker.io/{pggql_dockerhub_repo}:{tag}", True
    return f"docker.io/{pggql_dockerhub_repo}:pg{pg_major}", False


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--upstream-repo",
        default="rioriost/pggql",
        help="Upstream pggql GitHub repository (owner/name)",
    )
    parser.add_argument(
        "--tools-repo",
        default="rioriost/pggql-tools",
        help="pggql-tools GitHub repository (owner/name)",
    )
    parser.add_argument(
        "--pggql-dockerhub-repo",
        default="rioriost/pggql",
        help="Upstream pggql Docker Hub repository",
    )
    parser.add_argument(
        "--tools-dockerhub-repo",
        default="rioriost/pggql-tools",
        help="pggql-tools Docker Hub repository",
    )
    parser.add_argument(
        "--pggql-version",
        default="",
        help="Optional explicit pggql version or tag override",
    )
    parser.add_argument(
        "--force-test",
        action="store_true",
        help="Always mark needs_test=true even when release already exists",
    )
    parser.add_argument(
        "--force-release",
        action="store_true",
        help="Always mark needs_release=true even when release already exists",
    )
    parser.add_argument(
        "--github-output",
        default="",
        help="Optional path to $GITHUB_OUTPUT file",
    )
    args = parser.parse_args()

    github_token = os.environ.get("GITHUB_TOKEN", "").strip()
    pggql_version, pggql_tag, is_prerelease = resolve_latest_pggql_release(
        args.upstream_repo,
        override_version=args.pggql_version,
        github_token=github_token,
    )
    tools_tag = f"v{pggql_version}"

    gh_release_exists = check_github_release_exists(
        args.tools_repo,
        pggql_version,
        github_token=github_token,
    )
    dh_tag_exists = check_dockerhub_tag_exists(
        args.tools_dockerhub_repo,
        pggql_version,
    )

    needs_release = bool(args.force_release or not gh_release_exists or not dh_tag_exists)
    needs_test = bool(args.force_test or needs_release)

    pg18_image, pg18_on_dockerhub = resolve_pggql_runtime_image(
        args.pggql_dockerhub_repo,
        pggql_version,
        18,
    )
    pg19_image, pg19_on_dockerhub = resolve_pggql_runtime_image(
        args.pggql_dockerhub_repo,
        pggql_version,
        19,
    )

    matrix = {
        "include": [
            {
                "pg_major": "18",
                "pggql_version": pggql_version,
                "pggql_tag": pggql_tag,
                "pggql_image": pg18_image,
                "image_on_dockerhub": pg18_on_dockerhub,
            },
            {
                "pg_major": "19",
                "pggql_version": pggql_version,
                "pggql_tag": pggql_tag,
                "pggql_image": pg19_image,
                "image_on_dockerhub": pg19_on_dockerhub,
            },
        ]
    }

    summary = {
        "pggql_version": pggql_version,
        "pggql_tag": pggql_tag,
        "pggql_tools_tag": tools_tag,
        "is_prerelease": is_prerelease,
        "gh_release_exists": gh_release_exists,
        "dh_tag_exists": dh_tag_exists,
        "needs_test": needs_test,
        "needs_release": needs_release,
        "pg18_image": pg18_image,
        "pg19_image": pg19_image,
        "matrix": matrix,
    }
    print(json.dumps(summary, indent=2))

    if args.github_output:
        with open(args.github_output, "a", encoding="utf-8") as out_file:
            out_file.write(f"pggql_version={pggql_version}\n")
            out_file.write(f"pggql_tag={pggql_tag}\n")
            out_file.write(f"pggql_tools_tag={tools_tag}\n")
            out_file.write(f"is_prerelease={'true' if is_prerelease else 'false'}\n")
            out_file.write(f"gh_release_exists={'true' if gh_release_exists else 'false'}\n")
            out_file.write(f"dh_tag_exists={'true' if dh_tag_exists else 'false'}\n")
            out_file.write(f"needs_test={'true' if needs_test else 'false'}\n")
            out_file.write(f"needs_release={'true' if needs_release else 'false'}\n")
            out_file.write(f"pg18_image={pg18_image}\n")
            out_file.write(f"pg19_image={pg19_image}\n")
            out_file.write(f"matrix={json.dumps(matrix, separators=(',', ':'))}\n")

    return 0


if __name__ == "__main__":
    sys.exit(main())
