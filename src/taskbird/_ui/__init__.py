"""`taskbird ui`: a local web UI for run history.

Runs on the user's machine with their own credentials and reads the backend
directly, the same way the CLI does, so a deployment needs no extra
infrastructure to be monitored.

The server is a small JSON API plus one static page. Finished runs never
change, so it caches them: each refresh lists the window's run ids and only
fetches records that are new or still queued / running.

Every target is available as an environment to switch between, starting with
the one `--target` picked; API requests say which with `target`.

Pools report their current status (workers, queued and in progress runs)
from the backend on each refresh; their history is left to the cloud console.

Environment variables can be listed, set and deleted, but the API never returns a secret's value.

Queued and running runs can be cancelled.

Attachments are always served as downloads, never rendered: an HTML file a
task attached would otherwise run as a page on this server's origin.
"""

from __future__ import annotations

import json
import re
import shutil
import threading
import traceback
import webbrowser
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from datetime import timedelta
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from importlib.resources import files
from typing import TYPE_CHECKING
from urllib.parse import parse_qs, quote, unquote, urlsplit

from taskbird import Pool, TaskRun
from taskbird._attachments import Attachment, check_attachment_name
from taskbird._backend import deployment, make_backend, make_env_store
from taskbird._backend.abc import Backend, BackendError, EnvStore, PoolStatus, Var, check_var_name
from taskbird._inputs import InputError, params
from taskbird._runs import TERMINAL, utcnow
from taskbird._scheduler import cancel_run, describe_schedule, enqueue, find_task
from taskbird._source import source_fingerprint

if TYPE_CHECKING:
    from taskbird._config import Target
    from taskbird.cli import Project

# Run ids are uuids; anything else is refused before it reaches a file path or S3 key
RUN_PATH = re.compile(r"/api/runs/(?P<run_id>[0-9a-f-]{36})")
LOG_PATH = re.compile(r"/api/runs/(?P<run_id>[0-9a-f-]{36})/log")
ATTACHMENTS_PATH = re.compile(r"/api/runs/(?P<run_id>[0-9a-f-]{36})/attachments")
ATTACHMENT_PATH = re.compile(r"/api/runs/(?P<run_id>[0-9a-f-]{36})/attachments/(?P<name>[^/]+)")
CANCEL_PATH = re.compile(r"/api/runs/(?P<run_id>[0-9a-f-]{36})/cancel")
VAR_PATH = re.compile(r"/api/vars/(?P<name>[^/]+)")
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
        self._attachments: dict[str, list[Attachment]] = {}
        self._lock = threading.Lock()
        self._pool = ThreadPoolExecutor(FETCH_THREADS)

    def recent(self, since_hours: float, limit: int) -> list[TaskRun]:
        """Up to `limit` runs created in the last `since_hours`, newest first."""
        ids = self.backend.run_store.list_ids(utcnow() - timedelta(hours=since_hours))
        ids = ids[-limit:][::-1]
        with self._lock:
            stale = [run_id for run_id in ids if run_id not in self._runs or self._runs[run_id].status not in TERMINAL]
        fetched = self._pool.map(self.backend.run_store.get, stale)
        with self._lock:
            for run in fetched:
                if run is not None:
                    self._runs[run.run_id] = run
            return [self._runs[run_id] for run_id in ids if run_id in self._runs]

    def get(self, run_id: str) -> TaskRun | None:
        """One run by id, from any time: for finding a run outside the window."""
        with self._lock:
            run = self._runs.get(run_id)
            if run is not None and run.status in TERMINAL:
                return run
        run = self.backend.run_store.get(run_id)
        if run is not None:
            with self._lock:
                self._runs[run_id] = run
        return run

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

    def attachments(self, run_id: str) -> list[Attachment]:
        """A run's attachments. Cached once the run has finished, since nothing can be attached after that."""
        with self._lock:
            if run_id in self._attachments:
                return self._attachments[run_id]
        # Read the record first: tasks attach before their run is marked finished
        run = self.backend.run_store.get(run_id)
        found = self.backend.run_store.list_attachments(run_id)
        if run is not None and run.status in TERMINAL:
            with self._lock:
                self._attachments[run_id] = found
        return found


def _pool_json(pool: Pool) -> dict:
    return {
        "name": pool.pool_name,
        "cpu": pool.cpu,
        "memory": pool.memory,
        "disk": pool.disk,
        "min_workers": pool.min_workers,
        "max_workers": pool.max_workers,
        "tasks": [
            {"name": task.name, "schedule": describe_schedule(task), "params": params(task)} for task in pool.tasks
        ],
    }


def _run_json(run: TaskRun) -> dict:
    return json.loads(run.to_json())


def _attachment_json(attachment: Attachment) -> dict:
    return {
        "name": attachment.name,
        "size": attachment.size,
        "updated_at": attachment.updated_at.isoformat() if attachment.updated_at else None,
    }


def _pool_status_json(status: PoolStatus) -> dict:
    return {
        "queued": status.queued,
        "in_progress": status.in_progress,
        "workers": status.workers,
        "desired_workers": status.desired_workers,
        "metrics_url": status.metrics_url,
    }


def _var_json(var: Var) -> dict:
    return {
        "name": var.name,
        "secret": var.secret,
        "value": None if var.secret else var.value,
        "updated_at": var.updated_at.isoformat() if var.updated_at else None,
    }


class Environments:
    """A backend and run cache per target, created on first use.

    Creating one can fail (e.g. nothing is deployed yet), so failures aren't
    cached: the next request tries again, and works once a deploy finishes.
    """

    def __init__(self, project: Project):
        self.project = project
        self._caches: dict[str, RunCache] = {}
        self._env_stores: dict[str, EnvStore] = {}
        self._lock = threading.Lock()

    def target(self, name: str) -> Target:
        if name not in self.project.targets:
            raise LookupError(f"No target named {name!r}.")
        return self.project.targets[name]

    def env_store(self, name: str) -> EnvStore:
        """A target's environment variables, which (unlike its runs) exist before anything is deployed."""
        target = self.target(name)
        with self._lock:
            if name not in self._env_stores:
                self._env_stores[name] = make_env_store(target, self.project.root, self.project.name)
            return self._env_stores[name]

    def runs(self, name: str) -> RunCache:
        target = self.target(name)
        with self._lock:
            if name not in self._caches:
                backend = make_backend(target, self.project.root, self.project.name)
                self._caches[name] = RunCache(backend)
            return self._caches[name]


class App:
    """What the request handler serves."""

    def __init__(self, project: Project):
        self.project = project
        self.envs = Environments(project)
        self.info = {
            "name": project.name or project.root.name,
            "app": project.app,
            "target": project.target.name,
            "targets": [{"name": target.name, "cloud": target.cloud} for target in project.targets.values()],
            "pools": [_pool_json(pool) for pool in project.pools],
        }

    def deployment(self, target: str) -> dict:
        found = deployment(self.envs.target(target), self.project.name)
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

        def _download(self, backend: Backend, run_id: str, name: str):
            try:
                check_attachment_name(name)
            except ValueError:
                self._json(HTTPStatus.NOT_FOUND, {"error": "No such attachment."})
                return
            data = backend.run_store.open_attachment(run_id, name)
            if data is None:
                self._json(HTTPStatus.NOT_FOUND, {"error": "No such attachment."})
                return
            with closing(data):
                self.send_response(HTTPStatus.OK)
                self.send_header("Content-Type", "application/octet-stream")
                self.send_header("Content-Disposition", f"attachment; filename*=UTF-8''{quote(name)}")
                self.send_header("X-Content-Type-Options", "nosniff")
                self.send_header("Cache-Control", "no-store")
                # No Content-Length: the body is streamed, and HTTP/1.0 ends it by closing the connection
                self.end_headers()
                try:
                    shutil.copyfileobj(data, self.wfile)
                except (BrokenPipeError, ConnectionResetError):
                    pass  # the download was cancelled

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
            target = query.get("target", [app.project.target.name])[0]
            try:
                if url.path == "/":
                    self._send(HTTPStatus.OK, page, "text/html; charset=utf-8")
                elif url.path == "/api/project":
                    self._json(HTTPStatus.OK, app.info)
                elif match := RUN_PATH.fullmatch(url.path):
                    run = app.envs.runs(target).get(match["run_id"])
                    if run is None:
                        self._json(HTTPStatus.NOT_FOUND, {"error": f"No run {match['run_id']} on {target}."})
                    else:
                        self._json(HTTPStatus.OK, {"run": _run_json(run)})
                elif match := LOG_PATH.fullmatch(url.path):
                    text = app.envs.runs(target).log(match["run_id"])
                    if text is None:
                        self._json(HTTPStatus.NOT_FOUND, {"error": "No output saved for this run."})
                    else:
                        self._send(HTTPStatus.OK, text.encode(), "text/plain; charset=utf-8")
                elif match := ATTACHMENTS_PATH.fullmatch(url.path):
                    found = app.envs.runs(target).attachments(match["run_id"])
                    self._json(HTTPStatus.OK, {"attachments": [_attachment_json(a) for a in found]})
                elif match := ATTACHMENT_PATH.fullmatch(url.path):
                    self._download(app.envs.runs(target).backend, match["run_id"], unquote(match["name"]))
                elif url.path == "/api/deployment":
                    self._json(HTTPStatus.OK, app.deployment(target))
                elif url.path == "/api/vars":
                    found = app.envs.env_store(target).list()
                    self._json(HTTPStatus.OK, {"vars": [_var_json(var) for var in found]})
                elif url.path == "/api/pools":
                    found = app.envs.runs(target).backend.pool_status(app.project.pools)
                    self._json(HTTPStatus.OK, {"pools": {name: _pool_status_json(s) for name, s in found.items()}})
                elif url.path == "/api/runs":
                    hours = float(query.get("hours", [DEFAULT_HOURS])[0])
                    limit = min(int(query.get("limit", [DEFAULT_LIMIT])[0]), MAX_LIMIT)
                    runs = app.envs.runs(target).recent(hours, limit)
                    self._json(HTTPStatus.OK, {"runs": [_run_json(run) for run in runs]})
                else:
                    self._json(HTTPStatus.NOT_FOUND, {"error": "Not found."})
            except ValueError:
                self._json(HTTPStatus.BAD_REQUEST, {"error": "Bad query parameters."})
            except LookupError as e:
                self._json(HTTPStatus.NOT_FOUND, {"error": str(e)})
            except BackendError as e:
                self._json(HTTPStatus.SERVICE_UNAVAILABLE, {"error": str(e)})
            except Exception as e:  # noqa: BLE001
                # e.g. expired cloud credentials: report it rather than drop the connection
                traceback.print_exc()
                self._json(HTTPStatus.INTERNAL_SERVER_ERROR, {"error": str(e) or type(e).__name__})

        def _errors(self, action, bad_request: str):
            """Run `action`, answering with the error it raises, if any."""
            try:
                action()
            except InputError as e:
                self._json(HTTPStatus.BAD_REQUEST, {"error": str(e)})
            except (ValueError, KeyError, TypeError):
                self._json(HTTPStatus.BAD_REQUEST, {"error": bad_request})
            except LookupError as e:
                self._json(HTTPStatus.NOT_FOUND, {"error": str(e)})
            except BackendError as e:
                self._json(HTTPStatus.SERVICE_UNAVAILABLE, {"error": str(e)})
            except Exception as e:  # noqa: BLE001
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
            path = urlsplit(self.path).path

            def body() -> dict:
                length = int(self.headers.get("Content-Length", 0))
                data = json.loads(self.rfile.read(length))
                if not isinstance(data, dict):
                    raise TypeError
                return data

            def enqueue_task():
                request = body()
                pool, task = find_task(app.project.pools, request["task"])
                inputs = request.get("inputs", {})
                if not isinstance(inputs, dict):
                    raise TypeError
                env = app.envs.runs(request.get("target", app.project.target.name))
                self._json(HTTPStatus.CREATED, _run_json(enqueue(env.backend, pool, task.name, inputs=inputs)))

            def set_var():
                request = body()
                name, value, secret = check_var_name(request["name"]), request["value"], request.get("secret", True)
                if not isinstance(value, str) or not value or not isinstance(secret, bool):
                    raise ValueError
                app.envs.env_store(request.get("target", app.project.target.name)).put(name, value, secret)
                self._json(HTTPStatus.CREATED, {"name": name})

            def cancel(run_id: str):
                env = app.envs.runs(body().get("target", app.project.target.name))
                run, cancelled = cancel_run(env.backend, run_id)
                if run is None:
                    raise LookupError(f"No run {run_id}.")
                if not cancelled:
                    self._json(HTTPStatus.CONFLICT, {"error": f"It has already finished ({run.status.value})."})
                    return
                self._json(HTTPStatus.OK, {"run": _run_json(run)})

            if path == "/api/enqueue":
                self._errors(
                    enqueue_task,
                    'Expected {task, inputs?}, e.g. {"task": "default.ingest", "inputs": {"path": "a.csv"}}.',
                )
            elif match := CANCEL_PATH.fullmatch(path):
                self._errors(lambda: cancel(match["run_id"]), "Expected {target?}.")
            elif path == "/api/vars":
                self._errors(
                    set_var,
                    "Expected {name, value, secret}: a name of letters, digits or '_', a value, and whether it's secret.",
                )
            else:
                self._json(HTTPStatus.NOT_FOUND, {"error": "Not found."})

        def do_DELETE(self):
            # Browsers preflight cross-site DELETEs too, and this server never approves them
            if not self._trusted():
                return
            url = urlsplit(self.path)
            target = parse_qs(url.query).get("target", [app.project.target.name])[0]
            match = VAR_PATH.fullmatch(url.path)
            if not match:
                self._json(HTTPStatus.NOT_FOUND, {"error": "Not found."})
                return

            def delete_var():
                name = check_var_name(match["name"])
                if not app.envs.env_store(target).delete(name):
                    raise LookupError(f"No variable named {name!r}.")
                self._json(HTTPStatus.OK, {"name": name})

            self._errors(delete_var, "Bad variable name.")

    return Handler


def serve(project: Project, port: int, open_browser: bool = True, run_id: str | None = None):
    app = App(project)
    allowed = {f"127.0.0.1:{port}", f"localhost:{port}"}
    # Loopback only: the UI acts with the user's own credentials
    server = ThreadingHTTPServer(("127.0.0.1", port), make_handler(app, allowed))
    url = f"http://localhost:{port}"
    print(f"taskbird ui for {app.info['name']} ({project.target.name}) at {url}  (Ctrl+C to stop)")
    if open_browser:
        # The page reads env and run from its URL, to open on that run
        page = f"{url}/?env={quote(project.target.name)}&run={run_id}" if run_id else url
        threading.Timer(0.3, webbrowser.open, [page]).start()
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
