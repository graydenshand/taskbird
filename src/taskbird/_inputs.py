"""Task inputs: the keyword arguments a run passes to its task function.

Inputs are part of the run record, which is also the queue message, so they
must be JSON and small. Larger data should be passed by reference, such as a
path or a bucket key.
"""

from __future__ import annotations

import inspect
import json
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from taskbird import Task

MAX_BYTES = 16 * 1024
"""Well under SQS's 256 KB message limit, and small enough to show in run history."""


class InputError(ValueError):
    """Inputs a task can't take."""


def check_inputs(task: Task, inputs: dict) -> dict:
    """`inputs` as the task will receive them, after a round trip through JSON.

    Raises InputError if they aren't JSON, are too large, or don't match the
    task function's parameters. Checked when a run is queued, so mistakes
    reach whoever queued it rather than surfacing later as a failed run.
    """
    try:
        encoded = json.dumps(inputs, allow_nan=False)
    except (TypeError, ValueError) as e:
        raise InputError(f"Inputs for {task.qualified_name} must be JSON values: {e}.") from e
    if (size := len(encoded.encode())) > MAX_BYTES:
        raise InputError(
            f"Inputs for {task.qualified_name} are {size:,} bytes, over the {MAX_BYTES // 1024} KB limit. "
            "Pass a reference to large data instead, such as a path or key."
        )
    try:
        inspect.signature(task.func).bind(**inputs)
    except TypeError as e:
        raise InputError(f"Bad inputs for {task.qualified_name}: {e}.") from e
    return json.loads(encoded)


def params(task: Task) -> list[dict]:
    """The parameters a task can take by keyword, for the UI to ask for."""
    return [
        {"name": p.name, "required": p.default is inspect.Parameter.empty}
        for p in inspect.signature(task.func).parameters.values()
        if p.kind in (inspect.Parameter.POSITIONAL_OR_KEYWORD, inspect.Parameter.KEYWORD_ONLY)
    ]
