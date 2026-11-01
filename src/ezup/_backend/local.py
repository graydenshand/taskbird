"""Local backend: queues and run history as JSON files under a directory.

Files (rather than in-memory lists) let several `ezup start` processes and
`ezup enqueue` share queues, the same way they do in the cloud.
"""

import time
from datetime import datetime
from pathlib import Path

from ezup import TaskRun
from ezup._runs import run_id_floor

from .abc import Backend, Message, Queue, RunStore


def _atomic_write(path: Path, text: str):
    tmp = path.with_name(path.name + ".tmp")
    tmp.write_text(text)
    tmp.replace(path)


class DirQueue(Queue):
    """A queue backed by a directory. Workers claim a run by renaming its file."""

    def __init__(self, root: Path, poll_interval: float = 0.25):
        self.pending = root / "pending"
        self.claimed = root / "claimed"
        self.pending.mkdir(parents=True, exist_ok=True)
        self.claimed.mkdir(parents=True, exist_ok=True)
        self.poll_interval = poll_interval

    def put(self, run: TaskRun) -> None:
        _atomic_write(self.pending / f"{run.run_id}.json", run.to_json())

    def get(self, timeout: float) -> Message | None:
        deadline = time.monotonic() + timeout
        while True:
            # uuid7 run ids sort by creation time, so this is FIFO
            for path in sorted(self.pending.glob("*.json")):
                claimed = self.claimed / path.name
                try:
                    path.rename(claimed)
                except FileNotFoundError:
                    continue  # another worker claimed it first
                return Message(TaskRun.from_json(claimed.read_text()), str(claimed))
            if time.monotonic() >= deadline:
                return None
            time.sleep(self.poll_interval)

    def ack(self, message: Message) -> None:
        Path(message.receipt).unlink(missing_ok=True)


class DirRunStore(RunStore):
    """Run records as one JSON file per run, with its output in a .log file beside it."""

    def __init__(self, root: Path):
        self.root = root
        self.root.mkdir(parents=True, exist_ok=True)

    def put(self, run: TaskRun) -> None:
        _atomic_write(self.root / f"{run.run_id}.json", run.to_json())

    def get(self, run_id: str) -> TaskRun | None:
        try:
            return TaskRun.from_json((self.root / f"{run_id}.json").read_text())
        except FileNotFoundError:
            return None

    def put_log(self, run_id: str, text: str) -> None:
        _atomic_write(self.root / f"{run_id}.log", text)

    def get_log(self, run_id: str) -> str | None:
        try:
            return (self.root / f"{run_id}.log").read_text()
        except FileNotFoundError:
            return None

    def list_ids(self, since: datetime) -> list[str]:
        floor = run_id_floor(since)
        ids = (path.stem for path in self.root.glob("*.json"))
        return sorted(run_id for run_id in ids if run_id > floor)


class LocalBackend(Backend):
    """Everything under one directory, `.ezup/` in the project root by default."""

    def __init__(self, root: Path):
        self.root = root
        self._run_store = DirRunStore(root / "runs")

    def queue(self, pool_name: str) -> Queue:
        return DirQueue(self.root / "queues" / pool_name)

    @property
    def run_store(self) -> RunStore:
        return self._run_store
