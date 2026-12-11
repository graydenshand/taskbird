"""Files a task attaches to its run: reports, datasets, plots.

`taskbird.attach()` uploads straight away, so a file attached before a task
fails is kept, and can be downloaded while the run is still going.

Files go to the run the current thread is executing (see _context), so
threads a task starts itself can't attach.
"""

import io
import os
import re
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import BinaryIO

from taskbird._context import current

NAME = re.compile(r"[A-Za-z0-9_-][A-Za-z0-9 ._()-]{0,199}")
"""Names end up in file paths, S3 keys and URLs: no slashes, and no leading '.' (so no '..')."""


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
    context = current()
    if context is None:
        raise RuntimeError("taskbird.attach() only works inside a task run by a taskbird worker.")
    run_id, store = context.run_id, context.backend.run_store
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


def read_attachment(run, name: str) -> bytes | None:
    """The contents of a file attached to a run (a TaskRun or a run id); None if it has none by that name.

    Like `taskbird.get_run()`, it reads from the worker's target inside a task, and from the project's elsewhere.

    ```python
    last = taskbird.runs(daily_report, status="succeeded", since=None, limit=1)
    previous = taskbird.read_attachment(last[0], "report.csv") if last else None
    ```
    """
    from taskbird._history import _run_id, _store

    f = _store().open_attachment(_run_id(run), check_attachment_name(name))
    if f is None:
        return None
    with f:
        return f.read()
