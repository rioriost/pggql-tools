#!/usr/bin/env python3
# SPDX-License-Identifier: MIT

"""Synchronize docs/dockerhub_overview.md to the Docker Hub repository Overview page."""

from __future__ import annotations

import argparse
import base64
import json
import os
import pathlib
import sys
import urllib.error
import urllib.request


SHORT_DESCRIPTION = (
    "Offline, batch-first, resumable graph migration & verification CLI for PostgreSQL pggql"
)
MAX_OVERVIEW_BYTES = 25000
MAX_SHORT_BYTES = 100


def decode_jwt_scopes(token: str) -> list[str]:
    parts = token.split(".")
    if len(parts) < 2:
        return []
    payload_b64 = parts[1]
    padding = "=" * ((4 - len(payload_b64) % 4) % 4)
    try:
        raw = base64.urlsafe_b64decode(payload_b64 + padding)
        data = json.loads(raw.decode("utf-8"))
        if not isinstance(data, dict):
            return []
        scopes: list[str] = []
        access = data.get("access")
        if isinstance(access, list):
            for entry in access:
                if isinstance(entry, dict):
                    etype = entry.get("type", "")
                    ename = entry.get("name", "")
                    actions = entry.get("actions", [])
                    scopes.append(f"{etype}:{ename}:{actions}")
        for key in ("scope", "scopes", "permissions"):
            val = data.get(key)
            if val is not None:
                scopes.append(f"{key}={val}")
        return scopes
    except (ValueError, OSError):
        return []


def acquire_token(username: str, secret: str) -> tuple[str, str]:
    endpoints = [
        (
            "https://hub.docker.com/v2/auth/token",
            {"identifier": username, "secret": secret},
        ),
        (
            "https://hub.docker.com/v2/users/login/",
            {"username": username, "password": secret},
        ),
    ]
    for url, payload in endpoints:
        req = urllib.request.Request(
            url,
            data=json.dumps(payload).encode("utf-8"),
            headers={
                "Content-Type": "application/json",
                "Accept": "application/json",
                "User-Agent": "pggql-tools-ci/1.0",
            },
            method="POST",
        )
        try:
            with urllib.request.urlopen(req, timeout=15.0) as resp:
                data = json.loads(resp.read().decode("utf-8"))
                if isinstance(data, dict):
                    tok = data.get("access_token") or data.get("token")
                    if isinstance(tok, str) and tok:
                        return tok, url
        except urllib.error.HTTPError as exc:
            body = exc.read().decode("utf-8", errors="replace")
            print(f"Auth endpoint {url} returned HTTP {exc.code}: {body}", file=sys.stderr)
        except (urllib.error.URLError, TimeoutError, ValueError, OSError) as exc:
            print(f"Auth endpoint {url} failed: {exc}", file=sys.stderr)
    return "", ""


def try_patch_overview(
    token: str,
    repo: str,
    short_desc: str,
    full_desc: str,
) -> tuple[bool, int, str]:
    namespace, name = repo.split("/", 1)
    patch_body = json.dumps(
        {
            "description": short_desc,
            "full_description": full_desc,
        }
    ).encode("utf-8")
    create_body = json.dumps(
        {
            "namespace": namespace,
            "name": name,
            "description": short_desc,
            "full_description": full_desc,
            "is_private": False,
        }
    ).encode("utf-8")

    candidates = [
        ("PATCH", f"https://hub.docker.com/v2/repositories/{namespace}/{name}/", f"Bearer {token}", patch_body),
        ("PATCH", f"https://hub.docker.com/v2/repositories/{namespace}/{name}", f"Bearer {token}", patch_body),
        ("PATCH", f"https://hub.docker.com/v2/repositories/{namespace}/{name}/", f"JWT {token}", patch_body),
        ("PATCH", f"https://hub.docker.com/v2/namespaces/{namespace}/repositories/{name}", f"Bearer {token}", patch_body),
        ("POST", "https://hub.docker.com/v2/repositories/", f"Bearer {token}", create_body),
        ("POST", "https://hub.docker.com/v2/repositories/", f"JWT {token}", create_body),
    ]

    last_code = 0
    last_msg = ""
    for method, url, auth_header, body in candidates:
        req = urllib.request.Request(
            url,
            data=body,
            headers={
                "Content-Type": "application/json",
                "Accept": "application/json",
                "Authorization": auth_header,
                "User-Agent": "pggql-tools-ci/1.0",
            },
            method=method,
        )
        try:
            with urllib.request.urlopen(req, timeout=20.0) as resp:
                if 200 <= resp.status < 300:
                    print(f"Updated Docker Hub overview via {method} {url} (HTTP {resp.status})")
                    return True, resp.status, "OK"
        except urllib.error.HTTPError as exc:
            err_body = exc.read().decode("utf-8", errors="replace").strip()
            scheme = auth_header.split(" ", 1)[0]
            print(
                f"Attempt {method} {url} ({scheme}) -> HTTP {exc.code}: {err_body}",
                file=sys.stderr,
            )
            last_code = exc.code
            last_msg = err_body
        except (urllib.error.URLError, TimeoutError, OSError) as exc:
            last_msg = str(exc)
            print(f"Attempt {method} {url} failed: {exc}", file=sys.stderr)

    return False, last_code, last_msg


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--repo",
        default="rioriost/pggql-tools",
        help="Docker Hub repository (<namespace>/<name>)",
    )
    parser.add_argument(
        "--readme",
        default="docs/dockerhub_overview.md",
        help="Path to the Markdown file for the Docker Hub Overview tab",
    )
    parser.add_argument(
        "--short-description",
        default=SHORT_DESCRIPTION,
        help="Short description (<= 100 bytes)",
    )
    parser.add_argument(
        "--strict",
        action="store_true",
        help="Exit non-zero if Docker Hub rejects the metadata update",
    )
    args = parser.parse_args()

    readme_path = pathlib.Path(args.readme)
    if not readme_path.is_file():
        print(f"Overview file not found: {readme_path}", file=sys.stderr)
        return 1

    full_desc = readme_path.read_text(encoding="utf-8")
    full_bytes = len(full_desc.encode("utf-8"))
    short_bytes = len(args.short_description.encode("utf-8"))
    print(
        f"Overview markdown size: {full_bytes} / {MAX_OVERVIEW_BYTES} bytes; "
        f"short description: {short_bytes} / {MAX_SHORT_BYTES} bytes"
    )
    if full_bytes > MAX_OVERVIEW_BYTES:
        print(
            f"Overview file {readme_path} exceeds Docker Hub 25,000-byte limit ({full_bytes} bytes)",
            file=sys.stderr,
        )
        return 1
    if short_bytes > MAX_SHORT_BYTES:
        print(
            f"Short description exceeds Docker Hub 100-byte limit ({short_bytes} bytes)",
            file=sys.stderr,
        )
        return 1

    username = os.environ.get("DOCKERHUB_USER", "rioriost").strip()
    secret = os.environ.get("DOCKERHUB_TOKEN", "").strip()
    if not username or not secret:
        print("DOCKERHUB_USER or DOCKERHUB_TOKEN is not set; skipping sync.")
        return 1 if args.strict else 0

    token, auth_url = acquire_token(username, secret)
    if not token:
        print("Failed to acquire Docker Hub authentication token.", file=sys.stderr)
        return 1 if args.strict else 0

    scopes = decode_jwt_scopes(token)
    print(f"Authenticated via {auth_url}; token scope summary: {scopes}")

    ok, status_code, detail = try_patch_overview(
        token=token,
        repo=args.repo,
        short_desc=args.short_description,
        full_desc=full_desc,
    )
    if ok:
        return 0

    print(
        f"Docker Hub Overview PATCH failed (last HTTP {status_code}): {detail}\n"
        "Note: Docker Hub requires the Personal Access Token (DOCKERHUB_TOKEN) to have "
        "'Read, Write, Delete' (repo:admin) permissions at "
        "https://app.docker.com/settings/personal-access-tokens to update repository "
        "Overview metadata via /v2/repositories/.",
        file=sys.stderr,
    )
    return 1 if args.strict else 0


if __name__ == "__main__":
    raise SystemExit(main())
