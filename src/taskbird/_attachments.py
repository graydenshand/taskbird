"""Files a task attaches to its run: reports, datasets, plots.

`taskbird.attach()` uploads straight away, so a file attached before a task
fails is kept, and can be downloaded while the run is still going.

The worker sets the current run per thread, like log capture does, so several
pools can run tasks in one process. Threads a task starts itself have no
current run and can't attach.
"""

import io
import os
import re
import threading
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import TYPE_CHECKING, BinaryIO

if TYPE_CHECKING:
    from taskbird._backend.abc import RunStore

NAME = re.compile(r"[A-Za-z0-9_-][A-Za-z0-9 ._()-]{0,199}")
"""Names end up in file paths, S3 keys and URLs: no slashes, and no leading '.' (so no '..')."""

_local = threading.local()


@dataclass(frozen=True)
class Attachment:
    name: str
    size: int  # bytes
    updated_at: datetime | None = None


def check_attachment_name(name: str) -> str:
    """`name`, if it's a valid attachment name; ValueError otherwise."""
    if not isinstance(name, str) or not NAME.fullmatch(name) or name != name.rstrip():
        raise ValueError(
            f"Attachment name {name!r} must be 1-200 letters, digits, spaces or '._()-', "
            "and not start with '.' or a space or end with a space."
        )
    return name


@contextmanager
def collecting(run_id: str, store: RunStore):
    """Within this, `attach()` on this thread attaches files to run `run_id`."""
    _local.target = (run_id, store)
    try:
        yield
    finally:
        _local.target = None


def attach(source: str | os.PathLike | bytes | BinaryIO, name: str | None = None) -> str:
    """Attach a file to the current run, and return the name it's stored under.

    `source` is a path, bytes, or a binary file object (e.g. an `io.BytesIO`
    a plot was saved to). `name` defaults to a path's file name, and is
    required otherwise. A file object is attached whole, from its start if it
    can seek. Attaching a name again replaces the earlier file.

    ```python
    taskbird.attach("report.pdf")
    taskbird.attach(df.to_csv(index=False).encode(), name="listings.csv")
    ```
    """
    target = getattr(_local, "target", None)
    if target is None:
        raise RuntimeError("taskbird.attach() only works inside a task run by a taskbird worker.")
    run_id, store = target
    if isinstance(source, (bytes, bytearray, memoryview)):
        if name is None:
            raise ValueError("Pass a name when attaching bytes.")
        store.put_attachment(run_id, check_attachment_name(name), io.BytesIO(source))
    elif isinstance(source, (str, os.PathLike)):
        path = Path(source)
        name = check_attachment_name(path.name if name is None else name)
        with path.open("rb") as f:
            store.put_attachment(run_id, name, f)
    elif hasattr(source, "read"):
        if name is None:
            raise ValueError("Pass a name when attaching a file object.")
        if isinstance(source, io.TextIOBase):
            raise TypeError("Attach a binary file object (opened with 'rb'), not a text one.")
        # The whole file: a buffer just written to (e.g. by savefig) is positioned at its end
        if getattr(source, "seekable", lambda: False)():
            source.seek(0)
        store.put_attachment(run_id, check_attachment_name(name), source)
    else:
        raise TypeError(f"Can't attach {type(source).__name__}: pass a path, bytes or a binary file object.")
    return name
