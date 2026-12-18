# SPDX-License-Identifier: MIT
"""Incremental receipt transfer. The receipt is the last file published on both ends."""
import json
import os
from pathlib import Path
import shutil
import sys
import tarfile
import tempfile

from evidence import checksum, file_sha, matrix, read, require, validate

SUFFIX = "-receipt.json"


def receipts(folder, pod):
    return {r.name.removesuffix(SUFFIX): r for r in folder.glob(pod+"-*"+SUFFIX)}


def verify(folder, name, dest):
    path = folder/(name+SUFFIX)
    require(not path.is_symlink(), "receipt alias")
    rec = read(path)
    require(rec.pop("receiptSHA256") == checksum(rec) and rec["routeId"] == name, "receipt mismatch")
    validate(folder/name, dest.parent.name, dest.name, rec)
    return file_sha(path)


def pack(folder, pod, known, out, mode):
    expected = {n for n in matrix(folder.name) if n.startswith(pod+"-")}
    actual = receipts(folder, pod)
    require(expected and known.keys() <= actual.keys() <= expected, "changed or unexpected remote receipts")
    if mode == "full":
        require(actual.keys() == expected, "missing pod receipts")
    with tarfile.open(fileobj=out, mode="w|gz") as archive:
        for name, receipt in sorted(actual.items()):
            if name in known:
                require(known[name] == file_sha(receipt), "changed archived receipt "+name)
                # Recheck archived files on the final pass, even if no bytes need transfer.
                if mode != "partial":
                    verify(folder, name, folder)
                continue
            archive.add(folder/name, arcname=name)
            archive.add(receipt, arcname=receipt.name)


def install(stage, dest, pod, mode):
    expected = {n for n in matrix(dest.name) if n.startswith(pod+"-")}
    incoming = receipts(stage, pod)
    require(set(incoming) == {f.name for f in stage.iterdir() if f.is_dir()}, "missing directory or receipt")
    existing = receipts(dest, pod)
    combined = existing.keys() | incoming.keys()
    require(combined <= expected and (mode != "subset" or combined) and
            (mode != "full" or combined == expected), "incomplete or unexpected pod")
    for name in existing:
        verify(dest, name, dest)
    for name, receipt in incoming.items():
        digest = verify(stage, name, dest)
        if name in existing:
            require(file_sha(existing[name]) == digest, "conflicting receipt")
        elif (dest/name).exists():
            require(not (dest/name).is_symlink() and
                    {p.name: file_sha(p) for p in (dest/name).iterdir() if not p.is_symlink()}
                    == read(receipt)["files"] and not any(p.is_symlink() for p in (dest/name).iterdir()),
                    "conflicting incomplete transfer")
    for name, receipt in incoming.items():
        if name not in existing:
            if not (dest/name).exists():
                (stage/name).rename(dest/name)
            # Atomic, no replacement, even with concurrent collectors.
            (dest/receipt.name).hardlink_to(receipt)


def unpack(stream, dest, pod, mode):
    expected = {n for n in matrix(dest.name) if n.startswith(pod+"-")}
    with tempfile.TemporaryDirectory(dir=dest) as tmp:
        stage = Path(tmp)
        with tarfile.open(fileobj=stream, mode="r|gz") as archive:
            for entry in archive:
                path = Path(entry.name)
                require(not path.is_absolute() and path.parts and ".." not in path.parts, "unsafe archive path")
                if entry.isdir():
                    require(len(path.parts) == 1 and path.name in expected, "unexpected directory")
                    (stage/path).mkdir()
                else:
                    require(entry.isfile() and (len(path.parts) == 2 and path.parts[0] in expected or
                            len(path.parts) == 1 and path.name.endswith(SUFFIX)
                            and path.name.removesuffix(SUFFIX) in expected), "unexpected report")
                    with archive.extractfile(entry) as src, (stage/path).open("xb") as out:
                        shutil.copyfileobj(src, out)
        install(stage, dest, pod, mode)


def main():
    cmd, path, pod, mode = sys.argv[1:]
    folder = Path(path)
    if cmd == "index":
        print(json.dumps({n: file_sha(p) for n, p in receipts(folder, pod).items()}))
    elif cmd == "pack":
        pack(folder, pod, json.load(sys.stdin), sys.stdout.buffer, mode)
    elif cmd == "unpack":
        with Path("reports.tar.gz").open("rb") as stream:
            unpack(stream, folder, pod, mode)
    else:
        sys.exit("invalid command")


if __name__ == "__main__":
    try:
        main()
    except (KeyError, TypeError, ValueError, FileExistsError, tarfile.TarError) as exc:
        print(f"Invalid archive: {exc}", file=sys.stderr)
        sys.exit(os.EX_DATAERR)
