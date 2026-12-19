# SPDX-License-Identifier: MIT
"""Exercise the standalone installer with local downloads and an isolated PATH."""
import hashlib
import os
from pathlib import Path
import shutil
import subprocess
import tarfile
import tempfile
import unittest


INSTALLER = Path(__file__).resolve().parents[1]/"tools/install.sh"
ARCHIVE = "pggql-tools_1.2.3_linux_amd64.tar.gz"


class InstallTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.bin = self.root/"commands"
        self.stage = self.root/"private temp"
        self.output = self.root/"output"/"pggql-tools"
        self.bin.mkdir()
        self.stage.mkdir()
        for name in ("sed", "tr", "mktemp", "cp", "rm", "mkdir", "awk", "install", "tar", "gzip"):
            (self.bin/name).symlink_to(shutil.which(name))
        self.stub("uname", 'if [ "$1" = "-m" ]; then echo x86_64; else echo Linux; fi')
        self.stub("curl", """
            printf '%s\\n' "$4" >> downloads
            cp "${2##*/}" "$4"
        """)
        self.stub("go", """
            test "$1" = install
            echo "$@" > "$GOBIN/pggql-tools"
        """)
        source = self.root/"pggql-tools"
        source.write_text("archive executable")
        self.archive = self.root/ARCHIVE
        with tarfile.open(self.archive, "w:gz") as tar:
            tar.add(source, arcname="./pggql-tools")
        self.digest = hashlib.sha256(self.archive.read_bytes()).hexdigest()
        self.line = f"{self.digest}  {ARCHIVE}\n"
        self.sums = self.root/"SHA256SUMS"
        self.sums.write_text(self.line)

    def stub(self, name, body):
        file = self.bin/name
        file.write_text("#!/bin/sh\nset -eu\n" + body + "\n")
        file.chmod(0o755)

    def install(self, **options):
        env = dict(PATH=str(self.bin), TMPDIR=str(self.stage), INSTALL_DIR=str(self.output.parent),
                   VERSION="v1.2.3", **options)
        return subprocess.run(["/bin/sh", str(INSTALLER)], cwd=self.root, env=env,
                              capture_output=True, text=True, timeout=60)

    def test_verified_download_uses_private_temporary_directory(self):
        tool = shutil.which("sha256sum") or shutil.which("shasum")
        (self.bin/Path(tool).name).symlink_to(tool)
        result = self.install()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(self.output.read_text(), "archive executable")
        self.assertIn(self.digest, result.stdout)
        downloads = (self.root/"downloads").read_text().splitlines()
        self.assertEqual(len(downloads), 2)
        self.assertTrue(all(Path(p).parent.parent == self.stage for p in downloads))
        self.assertEqual(list(self.stage.iterdir()), [])

    def test_missing_or_invalid_checksum_cannot_replace_installed_executable(self):
        self.stub("sha256sum", f'echo "{self.digest}  -"')
        self.output.parent.mkdir()
        self.output.write_text("existing")
        for data in (None, "", self.line.replace(ARCHIVE, "other"), self.line*2,
                     "abc  " + ARCHIVE, "0"*64 + "  " + ARCHIVE, self.line.strip() + " extra"):
            with self.subTest(data=data):
                if data is None:
                    self.sums.unlink()
                else:
                    self.sums.write_text(data)
                result = self.install()
                self.assertNotEqual(result.returncode, 0)
                self.assertEqual(self.output.read_text(), "existing")
                self.assertEqual(list(self.stage.iterdir()), [])

    def test_missing_or_failed_checksum_tool_blocks_install(self):
        result = self.install()
        self.assertNotEqual(result.returncode, 0)
        self.assertFalse(self.output.exists())
        self.stub("sha256sum", f'echo "{self.digest}  -"\nexit 1')
        self.assertNotEqual(self.install().returncode, 0)
        self.assertFalse(self.output.exists())

    def test_explicit_go_install_and_missing_archive_fallback(self):
        self.assertEqual(self.install(USE_GO_INSTALL="1").returncode, 0)
        self.assertFalse((self.root/"downloads").exists())
        self.assertIn("pggql-tools@v1.2.3", self.output.read_text())
        self.output.unlink()
        self.archive.unlink()
        self.assertEqual(self.install().returncode, 0)
        self.assertIn("pggql-tools@v1.2.3", self.output.read_text())
        self.assertEqual(list(self.stage.iterdir()), [])
