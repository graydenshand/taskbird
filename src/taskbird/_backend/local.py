"""Local backend: queues and run history as JSON files under a directory.

Files (rather than in-memory lists) let several `taskbird start` processes and
`taskbird enqueue` share queues, the same way they do in the cloud.

A worker is its process id. Workers on one machine can tell whether another's
process is still running, so a run's worker is gone as soon as its process is.
"""

import fcntl
import json
import os
import shutil
import signal
import sys
import tempfile
import threading
import time
from collections.abc import Callable
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import BinaryIO

from taskbird import Pool, TaskRun
from taskbird._attachments import Attachment
from taskbird._runs import Heartbeat, run_id_floor, utcnow

from .abc import Backend, EnvStore, Message, PoolStatus, Queue, RunStore, Var, check_var_name


def _atomic_write(path: Path, text: str):
    # Named for the writing thread too: a worker's heartbeat and the watchdog can write the same path at once
    tmp = path.with_name(f"{path.name}.{os.getpid()}-{threading.get_ident()}.tmp")
    tmp.write_text(text)
    tmp.replace(path)


def pid_alive(pid: int) -> bool:
    """Whether a process with this id is running on this machine."""
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True  # someone else's process
    return True


class DirQueue(Queue):
    """A queue backed by a directory. Workers claim a run by renaming its file.

    Delayed runs wait in `delayed/`, named for when they're due, and move to
    `pending/` once they are. Claimed runs are renamed to <run_id>.<pid>.json,
    so a run whose worker process is gone can be found and recovered.
    """

    def __init__(self, root: Path, poll_interval: float = 0.25):
        self.pending = root / "pending"
        self.delayed = root / "delayed"
        self.claimed = root / "claimed"
        for path in (self.pending, self.delayed, self.claimed):
            path.mkdir(parents=True, exist_ok=True)
        self.poll_interval = poll_interval

    def put(self, run: TaskRun, delay: timedelta = timedelta(0)) -> None:
        if delay <= timedelta(0):
            _atomic_write(self.pending / f"{run.run_id}.json", run.to_json())
            return
        # Written under a name that doesn't end in .json, then renamed, so it's never seen half written
        due = int((time.time() + delay.total_seconds()) * 1000)
        _atomic_write(self.delayed / f"{due:013d}-{run.run_id}.json", run.to_json())

    def _release_due(self):
        """Move delayed runs that are due to pending/."""
        now = int(time.time() * 1000)
        # Zero-padded, so names sort by due time
        for path in sorted(self.delayed.glob("*.json")):
            due, _, name = path.name.partition("-")
            if int(due) > now:
                break
            try:
                path.rename(self.pending / name)
            except FileNotFoundError:
                continue  # another worker moved it first

    def get(self, timeout: float) -> Message | None:
        deadline = time.monotonic() + timeout
        while True:
            self._release_due()
            # uuid7 run ids sort by creation time, so this is FIFO
            for path in sorted(self.pending.glob("*.json")):
                claimed = self.claimed / f"{path.stem}.{os.getpid()}.json"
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

    def abandoned(self) -> list[Message]:
        found = []
        for path in sorted(self.claimed.glob("*.json")):
            _, _, pid = path.stem.partition(".")
            # Claimed before workers recorded their pid: nothing can say it's still running
            if pid and pid_alive(int(pid)):
                continue
            try:
                found.append(Message(TaskRun.from_json(path.read_text()), str(path)))
            except FileNotFoundError:
                continue  # acked meanwhile
        return found

    def discard(self, message: Message) -> None:
        Path(message.receipt).unlink(missing_ok=True)

    def counts(self) -> tuple[int, int]:
        """How many runs are pending, and claimed."""
        return sum(1 for _ in self.pending.glob("*.json")), sum(1 for _ in self.claimed.glob("*.json"))


class DirRunStore(RunStore):
    """Run records as one JSON file per run, with its output in a .log file
    and its attachments in a .files directory beside it.

    The open runs index is an empty file per run, at open/<pool>/<task>/<run_id>,
    and a task's max_active slots are a JSON list of run ids, at slots/<pool>/<task>.json.
    """

    def __init__(self, root: Path):
        self.root = root
        self.root.mkdir(parents=True, exist_ok=True)
        self.heartbeat_dir = root / "heartbeats"
        self.heartbeat_dir.mkdir(exist_ok=True)
        self.open_dir = root / "open"
        self.slots_dir = root / "slots"

    @contextmanager
    def _locked(self):
        """Held while a record is read and rewritten. One lock for every run: updates are few and quick."""
        with open(self.root / ".lock", "a") as f:
            fcntl.flock(f, fcntl.LOCK_EX)
            try:
                yield
            finally:
                fcntl.flock(f, fcntl.LOCK_UN)

    def _open_path(self, pool: str, task: str, run_id: str) -> Path:
        return self.open_dir / pool / task / run_id

    def put(self, run: TaskRun) -> None:
        if not run.over:
            path = self._open_path(run.pool, run.task, run.run_id)
            path.parent.mkdir(parents=True, exist_ok=True)
            path.touch()
        _atomic_write(self.root / f"{run.run_id}.json", run.to_json())
        if run.over:
            self.close(run.pool, run.task, run.run_id)

    def get(self, run_id: str) -> TaskRun | None:
        try:
            return TaskRun.from_json((self.root / f"{run_id}.json").read_text())
        except FileNotFoundError:
            return None

    def update(self, run_id: str, change: Callable[[TaskRun], TaskRun | None]) -> tuple[TaskRun | None, bool]:
        with self._locked():
            run = self.get(run_id)
            if run is None:
                return None, False
            changed = change(run)
            if changed is None:
                return run, False
            self.put(changed)
            return changed, True

    def open_ids(self, pool: str, task: str) -> list[str]:
        directory = self.open_dir / pool / task
        if not directory.is_dir():
            return []
        return sorted(path.name for path in directory.iterdir())

    def close(self, pool: str, task: str, run_id: str) -> None:
        self._open_path(pool, task, run_id).unlink(missing_ok=True)

    def update_slots(self, pool: str, task: str, change: Callable[[list[str]], list[str] | None]) -> list[str]:
        path = self.slots_dir / pool / f"{task}.json"
        with self._locked():
            try:
                holders = json.loads(path.read_text())
            except FileNotFoundError:
                holders = []
            changed = change(holders)
            if changed is None:
                return holders
            path.parent.mkdir(parents=True, exist_ok=True)
            _atomic_write(path, json.dumps(changed))
            return changed

    def put_heartbeat(self, heartbeat: Heartbeat) -> None:
        _atomic_write(self.heartbeat_dir / f"{heartbeat.run_id}.json", heartbeat.to_json())

    def delete_heartbeat(self, run_id: str) -> None:
        (self.heartbeat_dir / f"{run_id}.json").unlink(missing_ok=True)

    def heartbeats(self) -> list[Heartbeat]:
        found = []
        for path in sorted(self.heartbeat_dir.glob("*.json")):
            try:
                found.append(Heartbeat.from_json(path.read_text()))
            except FileNotFoundError:
                continue  # the run ended meanwhile
        return found

    def put_log(self, run_id: str, text: str) -> None:
        _atomic_write(self.root / f"{run_id}.log", text)

    def get_log(self, run_id: str) -> str | None:
        try:
            return (self.root / f"{run_id}.log").read_text()
        except FileNotFoundError:
            return None

    def _files(self, run_id: str) -> Path:
        return self.root / f"{run_id}.files"

    def put_attachment(self, run_id: str, name: str, data: BinaryIO) -> None:
        files = self._files(run_id)
        files.mkdir(exist_ok=True)
        # Written beside its final path and renamed into place, so readers never see part of a file.
        # Attachment names can't start with ".", so the temporary file is never listed.
        with tempfile.NamedTemporaryFile(dir=files, prefix=".", delete=False) as tmp:
            try:
                shutil.copyfileobj(data, tmp)
            except BaseException:
                Path(tmp.name).unlink()
                raise
        Path(tmp.name).replace(files / name)

    def list_attachments(self, run_id: str) -> list[Attachment]:
        try:
            paths = sorted(self._files(run_id).iterdir())
        except FileNotFoundError:
            return []
        found = []
        for path in paths:
            if path.name.startswith("."):
                continue
            stat = path.stat()
            found.append(Attachment(path.name, stat.st_size, datetime.fromtimestamp(stat.st_mtime, UTC)))
        return found

    def open_attachment(self, run_id: str, name: str) -> BinaryIO | None:
        try:
            return (self._files(run_id) / name).open("rb")
        except FileNotFoundError:
            return None

    def list_ids(self, since: datetime, until: datetime | None = None) -> list[str]:
        floor = run_id_floor(since)
        ceiling = None if until is None else run_id_floor(until)
        ids = (path.stem for path in self.root.glob("*.json"))
        return sorted(run_id for run_id in ids if run_id > floor and (ceiling is None or run_id < ceiling))


class FileEnvStore(EnvStore):
    """Environment variables as one JSON file, readable only by its owner.

    For local development: secret values are stored unencrypted, like a .env
    file. Keep the file out of version control (`.taskbird/` is git-ignored by default).
    """

    def __init__(self, path: Path):
        self.path = path
        self._lock = threading.Lock()  # `taskbird ui` serves requests on threads

    def _read(self) -> dict[str, dict]:
        try:
            return json.loads(self.path.read_text())
        except FileNotFoundError:
            return {}

    def _write(self, entries: dict[str, dict]):
        self.path.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.path.with_name(self.path.name + ".tmp")
        # Created owner-only, so secret values are never readable by others, even briefly
        fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
        with os.fdopen(fd, "w") as f:
            json.dump(entries, f, indent=2, sort_keys=True)
        tmp.replace(self.path)

    def values(self) -> dict[str, str]:
        return {name: entry["value"] for name, entry in self._read().items()}

    def put(self, name: str, value: str, secret: bool) -> None:
        check_var_name(name)
        with self._lock:
            entries = self._read()
            entries[name] = {"value": value, "secret": secret, "updated_at": utcnow().isoformat()}
            self._write(entries)

    def delete(self, name: str) -> bool:
        check_var_name(name)
        with self._lock:
            entries = self._read()
            if entries.pop(name, None) is None:
                return False
            self._write(entries)
            return True

    def list(self) -> list[Var]:
        found = []
        for name, entry in sorted(self._read().items()):
            secret = entry.get("secret", True)
            updated_at = datetime.fromisoformat(entry["updated_at"]) if entry.get("updated_at") else None
            found.append(Var(name, secret, None if secret else entry["value"], updated_at))
        return found


class LocalBackend(Backend):
    """Everything under one directory, `.taskbird/` in the project root by default."""

    heartbeat_interval = 2.0
    log_interval = 0.5  # a local file, so cheap to save often
    hold_interval = 2.0

    def __init__(self, root: Path):
        self.root = root
        self._run_store = DirRunStore(root / "runs")

    def queue(self, pool_name: str) -> DirQueue:
        return DirQueue(self.root / "queues" / pool_name)

    @property
    def run_store(self) -> RunStore:
        return self._run_store

    def worker_id(self) -> str:
        return str(os.getpid())

    def worker_gone(self, heartbeat: Heartbeat, now: datetime) -> str | None:
        # By process rather than heartbeat age, so a laptop waking from sleep doesn't find every run lost
        if not heartbeat.worker.isdigit():
            return super().worker_gone(heartbeat, now)
        if pid_alive(int(heartbeat.worker)):
            return None
        return f"its process ({heartbeat.worker}) exited"

    def stop_worker(self, worker: str, reason: str) -> None:
        if not worker.isdigit() or int(worker) == os.getpid():
            # Never this process: a worker running in the watchdog's own process (as in tests) can't be stopped
            return
        try:
            os.kill(int(worker), signal.SIGKILL)
        except ProcessLookupError:
            return
        print(f"Stopped worker process {worker}: {reason}", file=sys.stderr)

    def pool_status(self, pools: list[Pool]) -> dict[str, PoolStatus]:
        # Local workers are separate `taskbird start` processes, so only the queues can be counted
        found = {}
        for pool in pools:
            queued, in_progress = self.queue(pool.pool_name).counts()
            found[pool.pool_name] = PoolStatus(queued=queued, in_progress=in_progress)
        return found
