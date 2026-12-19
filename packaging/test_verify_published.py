# SPDX-License-Identifier: MIT
import hashlib
from io import BytesIO
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from verify_published import checked_download, smoke


class PublishedArtifactTest(unittest.TestCase):
    def test_only_write_a_uniquely_verified_file(self):
        payload = b"archive"
        line = hashlib.sha256(payload).hexdigest() + "  test.zip"
        with tempfile.TemporaryDirectory() as tmp:
            directory = Path(tmp)
            for sums in ([], [line, line], [line + ".bak"], ["a" * 64 + "  test.zip"]):
                with patch("urllib.request.urlopen", return_value=BytesIO(payload)), self.assertRaises(ValueError):
                    checked_download("https://example.invalid/", "test.zip", directory, sums)
                self.assertFalse((directory / "test.zip").exists())

    def test_smoke_test_checks_build_identity_and_commands(self):
        valid = dict(version="1.0.1", platform="linux/amd64", commit="abc0123")
        help_text = "".join("  " + cmd + "  description\n" for cmd in
                            ("plan", "load", "status", "resume", "verify", "publish", "version"))
        with patch("builtins.print"), patch("subprocess.check_output") as run:
            def exercise(info, usage):
                run.side_effect = [json.dumps(info), usage]
                smoke(["test"], "1.0.1", "linux/amd64", "abc0123" + "0" * 33)

            exercise(valid, help_text)
            for change in (dict(version="1.0.0"), dict(platform="linux/arm64"), dict(commit=""),
                           dict(commit="abc0124")):
                with self.assertRaises(ValueError):
                    exercise(dict(valid, **change), help_text)
            with self.assertRaises(ValueError):
                exercise(valid, help_text.replace("resume", "resumed"))
