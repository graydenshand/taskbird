"""Fingerprinting a project's source, to tell whether a deployment is current."""

import hashlib
import subprocess
from pathlib import Path


def source_fingerprint(root: Path) -> str | None:
    """A hash of the project's files, or None outside a git repository.

    Covers the files git would consider part of the project: tracked ones plus
    untracked ones that aren't ignored. It can differ from the image when
    files are .dockerignored but not .gitignored, so a mismatch means "may be
    out of date" rather than "is".
    """
    try:
        listing = subprocess.run(
            ["git", "ls-files", "-z", "--cached", "--others", "--exclude-standard"],
            cwd=root,
            capture_output=True,
            check=True,
        ).stdout
    except (OSError, subprocess.CalledProcessError):
        return None
    digest = hashlib.sha256()
    for name in sorted(set(filter(None, listing.split(b"\0")))):
        path = root / name.decode()
        if not path.is_file():
            continue  # deleted from the working tree but still tracked
        digest.update(name + b"\0" + hashlib.sha256(path.read_bytes()).digest())
    return digest.hexdigest()[:16]
