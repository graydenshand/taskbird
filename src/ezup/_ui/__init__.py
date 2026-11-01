"""`ezup ui`: a local web UI for run history.

Runs on the user's machine with their own credentials and reads the backend
directly, the same way the CLI does, so a deployment needs no extra
infrastructure to be monitored.

The server is a small JSON API plus one static page. Finished runs never
change, so it caches them: each refresh lists the window's run ids and only
fetches records that are new or still queued / running.

Every backend is available as an environment to switch between, whichever
one `--backend` picked; API requests say which with `backend`.
"""

import json
import re
import threading
import traceback
import webbrowser
from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from importlib.resources import files
from typing import TYPE_CHECKING
from urllib.parse import parse_qs, urlsplit

from ezup import Pool, Task, TaskRun
from ezup._backend import BACKENDS, CLOUD_BACKENDS, deployment, make_backend
from ezup._backend.abc import Backend, BackendError
from ezup._config import project_name
from ezup._runs import TERMINAL, utcnow
from ezup._source import source_fingerprint
from ezup._scheduler import enqueue, find_task_pool

if TYPE_CHECKING:
    from ezup.cli import Project

# Run ids are uuids; anything else is refused before it reaches a file path or S3 key
LOG_PATH = re.compile(r"/api/runs/(?P<run_id>[0-9a-f-]{36})/log")
DEFAULT_HOURS = 24
DEFAULT_LIMIT = 200
MAX_LIMIT = 1000
# Fetching runs one request each is slow against S3 unless done in parallel
FETCH_THREADS = 16


class RunCache:
    """Recent runs, fetching only records that may have changed."""

    def __init__(self, backend: Backend):
        self.backend = backend
        self._runs: dict[str, TaskRun] = {}
        self._logs: dict[str, str] = {}
        self._lock = threading.Lock()
        self._pool = ThreadPoolExecutor(FETCH_THREADS)

    def recent(self, since_hours: float, limit: int) -> list[TaskRun]:
        """Up to `limit` runs created in the last `since_hours`, newest first."""
        ids = self.backend.run_store.list_ids(utcnow() - timedelta(hours=since_hours))
        ids = ids[-limit:][::-1]
        with self._lock:
            stale = [
                run_id
                for run_id in ids
                if run_id not in self._runs or self._runs[run_id].status not in TERMINAL
            ]
        fetched = self._pool.map(self.backend.run_store.get, stale)
        with self._lock:
            for run in fetched:
                if run is not None:
                    self._runs[run.run_id] = run
            return [self._runs[run_id] for run_id in ids if run_id in self._runs]

    def log(self, run_id: str) -> str | None:
        """A run's output. Cached once the run has finished, since it's complete then."""
        with self._lock:
            if run_id in self._logs:
                return self._logs[run_id]
        # Read the record first: if it's finished, the log read after it is final
        run = self.backend.run_store.get(run_id)
        text = self.backend.run_store.get_log(run_id)
        if run is not None and run.status in TERMINAL and text is not None:
            with self._lock:
                self._logs[run_id] = text
        return text


def _duration(td: timedelta) -> str:
    seconds = int(td.total_seconds())
    for unit, size in (("d", 86400), ("h", 3600), ("m", 60)):
        if seconds % size == 0 and seconds >= size:
            return f"{seconds // size}{unit}"
    return f"{seconds}s"


def _schedule(task: Task) -> list[str]:
    parts = []
    if task.run_every is not None:
        parts.append(f"every {_duration(task.run_every)}")
    if task.run_once is not None:
        parts.append(f"once at {task.run_once.isoformat()}")
    if task.run_after is not None:
        parts.append(f"after {getattr(task.run_after, '__name__', task.run_after)}")
    return parts


def _pool_json(pool: Pool) -> dict:
    return {
        "name": pool.pool_name,
        "cpu": pool.cpu,
        "memory": pool.memory,
        "min_workers": pool.min_workers,
        "max_workers": pool.max_workers,
        "tasks": [{"name": task.name, "schedule": _schedule(task)} for task in pool.tasks],
    }


def _run_json(run: TaskRun) -> dict:
    return json.loads(run.to_json())


class Environments:
    """A backend and run cache per backend name, created on first use.

    Creating one can fail (e.g. nothing is deployed yet), so failures aren't
    cached: the next request tries again, and works once a deploy finishes.
    """

    def __init__(self, project: "Project"):
        self.project = project
        self._caches: dict[str, RunCache] = {}
        self._lock = threading.Lock()

    def runs(self, name: str) -> RunCache:
        if name not in BACKENDS:
            raise LookupError(f"No backend named {name!r}.")
        with self._lock:
            if name not in self._caches:
                self._caches[name] = RunCache(make_backend(name, self.project.root))
            return self._caches[name]


class App:
    """What the request handler serves."""

    def __init__(self, project: "Project"):
        self.project = project
        self.envs = Environments(project)
        try:
            name = project_name(project.root)
        except (ValueError, OSError):
            name = project.root.name
        self.info = {
            "name": name,
            "app": project.app,
            "backend": project.backend_name,
            "backends": [
                {"name": backend, "cloud": backend in CLOUD_BACKENDS} for backend in BACKENDS
            ],
            "pools": [_pool_json(pool) for pool in project.pools],
        }

    def deployment(self, backend: str) -> dict:
        if backend not in BACKENDS:
            raise LookupError(f"No backend named {backend!r}.")
        found = deployment(backend, self.project.root)
        if found is None:
            return {"cloud": False}
        local = source_fingerprint(self.project.root)
        return {
            "cloud": True,
            "name": found.name,
            "deployed": found.deployed,
            "status": found.status,
            "in_progress": found.in_progress,
            "failed": found.failed,
            "updated_at": found.updated_at.isoformat() if found.updated_at else None,
            "image": found.image,
            # None when either side is unknown, e.g. deployed before fingerprints existed
            "current": None if not (found.source and local) else found.source == local,
        }


def make_handler(app: App, allowed_hosts: set[str]):
    page = files(__package__).joinpath("index.html").read_bytes()

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, format, *args):
            pass  # polling every few seconds would flood the terminal

        def _send(self, status: int, body: bytes, content_type: str):
            self.send_response(status)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(body)

        def _json(self, status: int, data):
            self._send(status, json.dumps(data).encode(), "application/json")

        def _trusted(self) -> bool:
            # Rejecting other Host headers stops DNS rebinding: a web page
            # can't reach this server through a hostname it controls
            if self.headers.get("Host") not in allowed_hosts:
                self._json(HTTPStatus.FORBIDDEN, {"error": "Unexpected Host header."})
                return False
            return True

        def do_GET(self):
            if not self._trusted():
                return
            url = urlsplit(self.path)
            query = parse_qs(url.query)
            backend = query.get("backend", [app.project.backend_name])[0]
            try:
                if url.path == "/":
                    self._send(HTTPStatus.OK, page, "text/html; charset=utf-8")
                elif url.path == "/api/project":
                    self._json(HTTPStatus.OK, app.info)
                elif match := LOG_PATH.fullmatch(url.path):
                    text = app.envs.runs(backend).log(match["run_id"])
                    if text is None:
                        self._json(HTTPStatus.NOT_FOUND, {"error": "No output saved for this run."})
                    else:
                        self._send(HTTPStatus.OK, text.encode(), "text/plain; charset=utf-8")
                elif url.path == "/api/deployment":
                    self._json(HTTPStatus.OK, app.deployment(backend))
                elif url.path == "/api/runs":
                    hours = float(query.get("hours", [DEFAULT_HOURS])[0])
                    limit = min(int(query.get("limit", [DEFAULT_LIMIT])[0]), MAX_LIMIT)
                    runs = app.envs.runs(backend).recent(hours, limit)
                    self._json(HTTPStatus.OK, {"runs": [_run_json(run) for run in runs]})
                else:
                    self._json(HTTPStatus.NOT_FOUND, {"error": "Not found."})
            except ValueError:
                self._json(HTTPStatus.BAD_REQUEST, {"error": "Bad query parameters."})
            except LookupError as e:
                self._json(HTTPStatus.NOT_FOUND, {"error": str(e)})
            except BackendError as e:
                self._json(HTTPStatus.SERVICE_UNAVAILABLE, {"error": str(e)})
            except Exception as e:
                # e.g. expired cloud credentials: report it rather than drop the connection
                traceback.print_exc()
                self._json(HTTPStatus.INTERNAL_SERVER_ERROR, {"error": str(e) or type(e).__name__})

        def do_POST(self):
            if not self._trusted():
                return
            # Requiring JSON means a cross-site form can't post here: browsers
            # preflight JSON requests, and this server never approves them
            if self.headers.get("Content-Type") != "application/json":
                self._json(HTTPStatus.UNSUPPORTED_MEDIA_TYPE, {"error": "Send JSON."})
                return
            if urlsplit(self.path).path != "/api/enqueue":
                self._json(HTTPStatus.NOT_FOUND, {"error": "Not found."})
                return
            try:
                length = int(self.headers.get("Content-Length", 0))
                body = json.loads(self.rfile.read(length))
                pool = find_task_pool(app.project.pools, body["task"], body.get("pool"))
                backend = body.get("backend", app.project.backend_name)
                env = app.envs.runs(backend)
                run = enqueue(env.backend, pool, body["task"])
            except (ValueError, KeyError, TypeError):
                self._json(HTTPStatus.BAD_REQUEST, {"error": "Expected {pool, task}."})
            except LookupError as e:
                self._json(HTTPStatus.NOT_FOUND, {"error": str(e)})
            except BackendError as e:
                self._json(HTTPStatus.SERVICE_UNAVAILABLE, {"error": str(e)})
            except Exception as e:
                traceback.print_exc()
                self._json(HTTPStatus.INTERNAL_SERVER_ERROR, {"error": str(e) or type(e).__name__})
            else:
                self._json(HTTPStatus.CREATED, _run_json(run))

    return Handler


def serve(project: "Project", port: int, open_browser: bool = True):
    app = App(project)
    allowed = {f"127.0.0.1:{port}", f"localhost:{port}"}
    # Loopback only: the UI acts with the user's own credentials
    server = ThreadingHTTPServer(("127.0.0.1", port), make_handler(app, allowed))
    url = f"http://localhost:{port}"
    print(f"ezup ui for {app.info['name']} ({project.backend_name}) at {url}  (Ctrl+C to stop)")
    if open_browser:
        threading.Timer(0.3, webbrowser.open, [url]).start()
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
