# SPDX-License-Identifier: MIT
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest
from unittest.mock import patch

from release import image_tags, normalize, resolve


class ReleaseTest(unittest.TestCase):
    def test_branch_and_dry_run_do_not_publish(self):
        env = dict(GITHUB_EVENT_NAME="push", GITHUB_REF="refs/heads/main")
        self.assertEqual(resolve(env, "## [Unreleased]\n## [1.2.3] - today"), ("1.2.3", False))
        env.update(GITHUB_EVENT_NAME="workflow_dispatch", GITHUB_REF="refs/tags/v1.2.3")
        self.assertEqual(resolve(env, ""), ("1.2.3", False))
        self.assertEqual(image_tags("1.2.3", False), [])
        self.assertEqual(resolve(dict(env, PUBLISH="true"), ""), ("1.2.3", True))

    def test_tag_push_and_upstream_sync(self):
        for tag in ("v1.2.3", "pggql-tools-1.2.3"):
            env = dict(GITHUB_EVENT_NAME="push", GITHUB_REF="refs/tags/" + tag)
            self.assertEqual(resolve(env, ""), ("1.2.3", True))
            with self.assertRaises(ValueError):
                resolve(dict(env, INPUT_VERSION="1.2.4"), "")
        env = dict(GITHUB_EVENT_NAME="schedule", GITHUB_REF="refs/heads/main",
                   INPUT_VERSION="1.2.3", PUBLISH="true")
        self.assertEqual(resolve(env, ""), ("1.2.3", True))

    def test_invalid_versions_are_rejected(self):
        for version in ("1.0", "pggql-tools-pggql-v1.0.0", "1.2.3\npublish=true", "1.0.0/../", "1.2.3+build", "v1.0.0-01"):
            with self.assertRaises(ValueError):
                normalize(version)
        with self.assertRaises(ValueError):
            resolve(dict(GITHUB_EVENT_NAME="schedule", GITHUB_REF="refs/heads/main"), "")

    @patch("release.subprocess.check_output", return_value="v1.9.1\npggql-tools-2.0.0\n")
    def test_prereleases_and_backports_do_not_update_latest(self, git):
        self.assertEqual(image_tags("2.1.0-preview.1", True), ["2.1.0-preview.1", "v2.1.0-preview.1"])
        self.assertEqual(image_tags("1.10.0", True), ["1.10.0", "v1.10.0"])
        self.assertEqual(image_tags("2.0.1", True), ["2.0.1", "v2.0.1", "latest"])

    @patch("release.subprocess.check_output")
    def test_existing_release_tag_must_match_head(self, git):
        git.side_effect = ["v1.2.3\n", "old", "new"]
        with self.assertRaisesRegex(ValueError, "another commit"):
            image_tags("1.2.3", True)
        git.side_effect = ["v1.2.3\n", "same", "same"]
        self.assertIn("latest", image_tags("1.2.3", True))

    def test_debian_prereleases_sort_before_stable(self):
        script = Path(__file__).resolve().parents[1]/"tools/build-deb-package.sh"
        # Print the exact environment passed to the builder without using Docker.
        with tempfile.TemporaryDirectory() as tmp:
            stub = Path(tmp)/"container"
            stub.write_text('#!/bin/sh\nprintf "%s\\n" "$@"\n')
            stub.chmod(0o755)
            env = dict(os.environ, CONTAINER=str(stub), BUILD_DATE="now", VCS_REF="test")
            for raw, expected in (("v1.0.0", "1.0.0"), ("1.0.0-rc3", "1.0.0~rc3"),
                                  ("pggql-tools-1.0.0-dev.2", "1.0.0~dev.2"),
                                  ("1.0.0-preview-a", "1.0.0~preview-a")):
                output = subprocess.check_output(["sh", str(script), raw, tmp], env=env, text=True)
                self.assertIn("DEB_VERSION=" + expected, output.splitlines())
                if "~" in expected and shutil.which("dpkg"):
                    subprocess.run(["dpkg", "--compare-versions", expected+"-1", "lt", "1.0.0-1"], check=True)
