"""Prometheus metrics on a separate listener ([metrics] port).

The metrics carry per-user labels and live traffic. With [metrics] port they
must be served only by their own listener (never the API one), without CORS
headers, and that listener must start and stop together with the app.
"""

import asyncio
import hashlib
import importlib.util
import os
import pathlib
import re
import signal
import socket
import sqlite3
import sys
import tempfile
import unittest
import warnings
from unittest import mock

import aiohttp
import aiohttp.test_utils
import aiohttp.web

from llmproxy import auth, config, health, metrics
from llmproxy.app import create_app, reload_config
from llmproxy.db import DatabaseError

from . import mockbackend

REPO = pathlib.Path(__file__).resolve().parent.parent

CORS_HEADERS = (
    "Access-Control-Allow-Origin",
    "Access-Control-Allow-Headers",
    "Access-Control-Expose-Headers",
)

ORIGIN = {"Origin": "https://elsewhere.example"}

_LABEL = re.compile(r'(\w+)="([^"]*)"')


def _samples(text, name):
    """Yield (labels, value) of every sample of metric ``name``."""
    for line in text.splitlines():
        if line.startswith(name + "{"):
            labels, value = line[len(name):].rsplit(" ", 1)
            yield dict(_LABEL.findall(labels)), float(value)
        elif line.startswith(name + " "):
            yield {}, float(line.rsplit(" ", 1)[1])


def _value(text, name, **labels):
    for got, value in _samples(text, name):
        if got == labels:
            return value
    return 0.0


def _total(text, name):
    return sum(value for _, value in _samples(text, name))


def _refuses(port):
    try:
        socket.create_connection(("127.0.0.1", port), timeout=2).close()
    except ConnectionRefusedError:
        return True
    return False


def _bindable(port):
    # SO_REUSEADDR: a closed connection's TIME_WAIT must not count, only a
    # socket still listening on the port.
    s = socket.socket()
    try:
        s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        s.bind(("127.0.0.1", port))
        s.listen()
        return True
    except OSError:
        return False
    finally:
        s.close()


async def _get(port, path="/metrics", headers=None, method="GET"):
    async with aiohttp.ClientSession() as s:
        async with s.request(method, "http://127.0.0.1:%d%s" % (port, path),
                headers=headers) as res:
            return res.status, res.headers, await res.text()


async def _raw(port, target, method="GET", headers=ORIGIN):
    """Send one request with a verbatim request target (absolute form,
    percent-encoding and dot segments untouched by a client library)."""
    reader, writer = await asyncio.open_connection("127.0.0.1", port)
    lines = ["%s %s HTTP/1.1" % (method, target), "Host: 127.0.0.1:%d" % port,
        "Content-Length: 0", "Connection: close"]
    lines += ["%s: %s" % kv for kv in headers.items()]
    writer.write(("\r\n".join(lines) + "\r\n\r\n").encode())
    data = await reader.read()
    writer.close()
    await writer.wait_closed()
    head, _, body = data.partition(b"\r\n\r\n")
    return int(head.split()[1]), head.decode("latin-1"), body


def _cfg(db_path, **metrics_cfg):
    return {
        "timeout_connect": 1,
        "timeout_read": 1,
        "http_origin": "*",
        "db": {"uri": "sqlite://%s" % db_path},
        "backends": {},
        "metrics": metrics_cfg,
    }


class _AppTestCase(aiohttp.test_utils.AioHTTPTestCase):
    async def asyncSetUp(self):
        warnings.simplefilter("ignore", category=aiohttp.web.NotAppKeyWarning)
        auth.flush_cache()
        self.db_fd, self.db_path = tempfile.mkstemp()
        await super().asyncSetUp()

    async def asyncTearDown(self):
        await super().asyncTearDown()
        os.close(self.db_fd)
        os.unlink(self.db_path)


class TestSeparateListener(_AppTestCase):
    async def get_application(self):
        self.port = aiohttp.test_utils.unused_port()
        cfg = _cfg(self.db_path, port=self.port)
        cfg["host"] = "127.0.0.1"  # the API host; [metrics] host unset
        return await create_app(cfg)

    async def test_api_listener_does_not_serve_metrics(self):
        for method in ("GET", "HEAD"):
            res = await self.client.request(method, "/metrics")
            self.assertEqual(res.status, 404, method)
            self.assertNotIn("llmproxy_", await res.text())

    async def test_api_listener_never_serves_metrics(self):
        # Every method and spelling of the path the router could map to it.
        targets = ("/metrics", "/%6Detrics", "/%6d%65trics", "/metrics/",
            "/metrics?x=1", "//metrics", "/./metrics", "/v1/../metrics",
            "http://127.0.0.1:%d/metrics" % self.server.port)
        for method in ("GET", "HEAD", "POST", "OPTIONS"):
            for target in targets:
                with self.subTest(method=method, target=target):
                    status, _, body = await _raw(self.server.port, target,
                        method)
                    self.assertEqual(status, 404)
                    self.assertNotIn(b"llmproxy_", body)

    async def test_metrics_listener_binds_the_api_host(self):
        # No [metrics] host: the API host (127.0.0.1 here), not 0.0.0.0.
        self.assertEqual(
            [addr[0] for addr in self.app["metrics_runner"].addresses],
            ["127.0.0.1"])

    async def test_preflight_on_metrics_listener_has_no_cors(self):
        status, head, _ = await _raw(self.port, "/metrics", "OPTIONS",
            dict(ORIGIN, **{"Access-Control-Request-Method": "GET"}))
        self.assertEqual(status, 405)
        self.assertNotIn("access-control-", head.lower())

    async def test_metrics_listener_serves_metrics_without_cors(self):
        status, headers, text = await _get(self.port, headers=ORIGIN)
        self.assertEqual(status, 200)
        self.assertTrue(headers["Content-Type"].startswith("text/plain"))
        self.assertIn("# TYPE llmproxy_requests_total counter", text)
        for name in CORS_HEADERS:
            self.assertNotIn(name, headers)
        # None of the API middlewares runs there.
        self.assertNotIn("X-Request-ID", headers)

    async def test_api_requests_are_visible_on_metrics_listener(self):
        _, _, text = await _get(self.port)
        before = _value(text, "llmproxy_requests_total",
            method="GET", path="/v1/models", status="401")

        for _ in range(3):
            res = await self.client.get("/v1/models")
            self.assertEqual(res.status, 401)

        _, _, text = await _get(self.port)
        after = _value(text, "llmproxy_requests_total",
            method="GET", path="/v1/models", status="401")
        self.assertEqual(after, before + 3)

    async def test_scrapes_are_not_api_traffic(self):
        _, _, first = await _get(self.port)
        for path in ("/metrics", "/metrics", "/nope"):
            await _get(self.port, path)
        _, _, last = await _get(self.port)

        self.assertEqual(_total(last, "llmproxy_requests_total"),
            _total(first, "llmproxy_requests_total"))
        self.assertEqual(_value(last, "llmproxy_active_requests"), 0)

    async def test_metrics_listener_serves_nothing_else(self):
        for path in ("/readyz", "/v1/models"):
            status, _, _ = await _get(self.port, path)
            self.assertEqual(status, 404, path)

    async def test_api_keeps_cors(self):
        res = await self.client.get("/readyz", headers=ORIGIN)
        self.assertEqual(res.status, 200)
        self.assertEqual(res.headers["Access-Control-Allow-Origin"], "*")


class TestCustomPath(_AppTestCase):
    async def get_application(self):
        self.port = aiohttp.test_utils.unused_port()
        return await create_app(_cfg(self.db_path, host="127.0.0.1",
            port=self.port, path="/internal/prom"))

    async def test_custom_path_only_on_metrics_listener(self):
        status, _, text = await _get(self.port, "/internal/prom")
        self.assertEqual(status, 200)
        self.assertIn("llmproxy_requests_total", text)
        status, _, _ = await _get(self.port, "/metrics")
        self.assertEqual(status, 404)
        res = await self.client.get("/internal/prom")
        self.assertEqual(res.status, 404)


class TestCompatMode(_AppTestCase):
    """No [metrics] port: metrics stay on the API listener, as before."""

    async def get_application(self):
        return await create_app(_cfg(self.db_path))

    async def test_metrics_on_api_listener_without_cors(self):
        for method in ("GET", "HEAD", "OPTIONS"):
            res = await self.client.request(method, "/metrics",
                headers=ORIGIN)
            self.assertEqual(res.status, 200, method)
            for name in CORS_HEADERS:
                self.assertNotIn(name, res.headers, method)

        res = await self.client.get("/metrics")
        self.assertIn("llmproxy_requests_total", await res.text())

    async def test_other_routes_keep_cors(self):
        res = await self.client.get("/readyz", headers=ORIGIN)
        self.assertEqual(res.headers["Access-Control-Allow-Origin"], "*")
        res = await self.client.options("/v1/chat/completions",
            headers=ORIGIN)
        self.assertEqual(res.headers["Access-Control-Allow-Origin"], "*")


class TestCompatModePaths(unittest.IsolatedAsyncioTestCase):
    """No CORS on the metrics however the path is configured or spelled."""

    CASES = (
        # (configured path, request paths that the router serves it at)
        ("/metrics", ("/metrics", "/%6Detrics")),
        ("", ("/",)),
        ("/m/{x}", ("/m/abc", "/m/other")),
    )

    def setUp(self):
        warnings.simplefilter("ignore", category=aiohttp.web.NotAppKeyWarning)

    async def test_no_cors_on_any_spelling(self):
        preflight = dict(ORIGIN, **{"Access-Control-Request-Method": "GET"})
        for configured, request_paths in self.CASES:
            fd, db_path = tempfile.mkstemp()
            app = await create_app(_cfg(db_path, path=configured))
            try:
                async with aiohttp.test_utils.TestClient(
                        aiohttp.test_utils.TestServer(app)) as client:
                    for path in request_paths:
                        for method, headers, status in (
                                ("GET", ORIGIN, 200),
                                ("HEAD", ORIGIN, 200),
                                ("OPTIONS", preflight, 200)):
                            with self.subTest(configured=configured,
                                    path=path, method=method):
                                res = await client.request(method, path,
                                    headers=headers)
                                self.assertEqual(res.status, status)
                                if method == "GET":
                                    self.assertIn("llmproxy_",
                                        await res.text())
                                for name in CORS_HEADERS:
                                    self.assertNotIn(name, res.headers)
                    # The API around it keeps its CORS headers.
                    res = await client.get("/readyz", headers=ORIGIN)
                    self.assertEqual(
                        res.headers["Access-Control-Allow-Origin"], "*")
            finally:
                os.close(fd)
                os.unlink(db_path)


class TestOverlappingMetricsPath(unittest.IsolatedAsyncioTestCase):
    """A templated metrics path that also matches API paths must not take
    CORS away from the API: only the metrics responses lose it."""

    CASES = (
        # (configured path, a path only the metrics serve)
        ("/{x:.*}", "/anything"),
        ("/v1/{x}", "/v1/anything"),
    )

    def setUp(self):
        warnings.simplefilter("ignore", category=aiohttp.web.NotAppKeyWarning)

    async def test_api_keeps_cors_metrics_do_not(self):
        def preflight(method):
            return dict(ORIGIN, **{"Access-Control-Request-Method": method})

        for configured, metrics_only in self.CASES:
            fd, db_path = tempfile.mkstemp()
            app = await create_app(_cfg(db_path, path=configured))
            try:
                async with aiohttp.test_utils.TestClient(
                        aiohttp.test_utils.TestServer(app)) as client:
                    # The API, as before: CORS on its responses and on the
                    # preflights of its routes.
                    for method, path, headers in (
                            ("GET", "/readyz", ORIGIN),
                            ("OPTIONS", "/readyz", preflight("GET")),
                            ("OPTIONS", "/v1/chat/completions",
                                preflight("POST")),
                            ("OPTIONS", "/v1/models", preflight("GET"))):
                        with self.subTest(configured=configured, path=path,
                                method=method):
                            res = await client.request(method, path,
                                headers=headers)
                            self.assertEqual(res.status, 200)
                            self.assertEqual(res.headers.get(
                                "Access-Control-Allow-Origin"), "*")
                    # The metrics: no CORS, also on their preflight.
                    for method, headers in (("GET", ORIGIN),
                            ("OPTIONS", preflight("GET"))):
                        with self.subTest(configured=configured,
                                path=metrics_only, method=method):
                            res = await client.request(method, metrics_only,
                                headers=headers)
                            self.assertEqual(res.status, 200)
                            if method == "GET":
                                self.assertIn("llmproxy_", await res.text())
                            for name in CORS_HEADERS:
                                self.assertNotIn(name, res.headers)
            finally:
                os.close(fd)
                os.unlink(db_path)


class TestDisabled(_AppTestCase):
    async def get_application(self):
        self.port = aiohttp.test_utils.unused_port()
        return await create_app(_cfg(self.db_path, enabled=False,
            host="127.0.0.1", port=self.port))

    async def test_disabled_serves_metrics_nowhere(self):
        res = await self.client.get("/metrics")
        self.assertEqual(res.status, 404)
        self.assertTrue(_refuses(self.port))


class TestLifecycle(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        warnings.simplefilter("ignore", category=aiohttp.web.NotAppKeyWarning)
        self.db_fd, self.db_path = tempfile.mkstemp()
        self.port = aiohttp.test_utils.unused_port()

    def tearDown(self):
        os.close(self.db_fd)
        os.unlink(self.db_path)

    def cfg(self):
        return _cfg(self.db_path, host="127.0.0.1", port=self.port)

    async def test_app_cleanup_releases_the_port(self):
        server = aiohttp.test_utils.TestServer(await create_app(self.cfg()))
        await server.start_server()
        try:
            status, _, _ = await _get(self.port)
            self.assertEqual(status, 200)
        finally:
            await server.close()

        self.assertTrue(_refuses(self.port))
        self.assertTrue(_bindable(self.port))

    async def test_busy_port_is_a_startup_error(self):
        busy = socket.create_server(("127.0.0.1", self.port))
        try:
            with self.assertRaises(metrics.ListenerError) as cm:
                await create_app(self.cfg())
        finally:
            busy.close()
        self.assertIn("[metrics] port = %d" % self.port, str(cm.exception))

    async def test_failed_database_wait_closes_the_listener(self):
        with mock.patch("llmproxy.health.check_db",
                mock.AsyncMock(side_effect=DatabaseError("down"))):
            with self.assertRaises(DatabaseError):
                await create_app(self.cfg())
        self.assertTrue(_refuses(self.port))
        self.assertTrue(_bindable(self.port))


class TestStartupOrder(unittest.IsolatedAsyncioTestCase):
    """The metrics port answers while the proxy waits for the database, so
    a liveness probe on it does not kill a pod that is only waiting."""

    def setUp(self):
        warnings.simplefilter("ignore", category=aiohttp.web.NotAppKeyWarning)
        self.db_fd, self.db_path = tempfile.mkstemp()

    def tearDown(self):
        os.close(self.db_fd)
        os.unlink(self.db_path)

    async def test_metrics_served_while_waiting_for_the_database(self):
        port = aiohttp.test_utils.unused_port()
        health.DB_UP.set(0)  # as in a fresh process
        waiting, release = asyncio.Event(), asyncio.Event()

        async def check_db(app):
            waiting.set()
            await release.wait()
            health._set_healthy(app, True)

        with mock.patch("llmproxy.health.check_db", check_db):
            task = asyncio.create_task(create_app(
                _cfg(self.db_path, host="127.0.0.1", port=port)))
            await asyncio.wait_for(waiting.wait(), 5)
            try:
                status, _, text = await _get(port)
            finally:
                release.set()
                app = await task
        server = aiohttp.test_utils.TestServer(app)
        await server.start_server()
        await server.close()

        self.assertEqual(status, 200)
        self.assertEqual(_value(text, "llmproxy_db_up"), 0)


class TestConfig(unittest.TestCase):
    def check(self, metrics_cfg, port=8080):
        config.validate({"port": port, "metrics": metrics_cfg})

    def test_valid(self):
        self.check({})
        self.check({"enabled": True, "path": "/metrics"})
        self.check({"port": 9090})
        self.check({"port": 9090, "host": "0.0.0.0", "path": "/m"})

    def test_invalid(self):
        for bad in (
            {"port": 0},
            {"port": 65536},
            {"port": "9090"},
            {"port": 9090.0},
            {"port": True},
            {"port": 8080},  # the API port
            {"host": "0.0.0.0"},  # host without port
            {"host": "", "port": 9090},
            {"host": 1, "port": 9090},
            {"path": "metrics"},
            {"path": 1},
        ):
            with self.subTest(bad=bad):
                with self.assertRaises(config.ConfigError):
                    self.check(bad)
        with self.assertRaises(config.ConfigError):
            config.validate({"metrics": "yes"})


class TestReload(unittest.TestCase):
    """SIGHUP does not apply [metrics]; it must not look like it does."""

    def reload(self, running, in_file):
        app = aiohttp.web.Application()
        app["config"] = {"_path": "dummy.toml", "backends": {},
            "metrics": running}
        with mock.patch("llmproxy.config.load",
                return_value={"backends": {}, "metrics": in_file}):
            reload_config(app)
        return app

    def test_changed_metrics_warn(self):
        with self.assertLogs("aiohttp.web", "WARNING") as logs:
            app = self.reload({"path": "/metrics"},
                {"path": "/metrics", "port": 9095})
        self.assertIn("[metrics] changed", logs.output[0])
        self.assertIn("restart", logs.output[0])
        # Nothing about the running listener changed.
        self.assertEqual(app["config"]["metrics"], {"path": "/metrics"})

    def test_unchanged_metrics_do_not_warn(self):
        with self.assertNoLogs("aiohttp.web", "WARNING"):
            self.reload({"port": 9095}, {"port": 9095})


class TestConfigBackwardCompat(unittest.IsolatedAsyncioTestCase):
    """[metrics] sections a proxy started with before must still start.

    A config the new validation rejects is a pod that no longer comes up
    after an image update, with no config change."""

    STARTED_BEFORE = (
        {},
        {"enabled": True, "path": "/metrics"},
        {"path": ""},  # served at "/"
        {"path": "/m/{x}"},
        {"enabled": False},
        {"enabled": False, "path": "nope"},
        {"enabled": False, "path": 1},
        {"enabled": False, "host": "", "port": "x"},
    )

    def setUp(self):
        warnings.simplefilter("ignore", category=aiohttp.web.NotAppKeyWarning)

    async def test_configs_that_started_before_still_start(self):
        for metrics_cfg in self.STARTED_BEFORE:
            with self.subTest(metrics=metrics_cfg):
                fd, path = tempfile.mkstemp()
                try:
                    config.validate({"port": 8080, "metrics": metrics_cfg})
                    server = aiohttp.test_utils.TestServer(
                        await create_app(_cfg(path, **metrics_cfg)))
                    await server.start_server()
                    await server.close()
                finally:
                    os.close(fd)
                    os.unlink(path)


def _default_sigint():
    # A test runner started as a background job of a non-interactive shell
    # (`python -m unittest &`) ignores SIGINT, and the child would inherit
    # that: the proxy then never sees the Ctrl-C the tests send.
    signal.signal(signal.SIGINT, signal.SIG_DFL)


class TestProcess(unittest.IsolatedAsyncioTestCase):
    """The real entry point: signals, startup errors, startup warning."""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.db_path = os.path.join(self.tmp.name, "db.sqlite")
        self.api_port = aiohttp.test_utils.unused_port()
        self.metrics_port = aiohttp.test_utils.unused_port()

    def tearDown(self):
        self.tmp.cleanup()

    async def start(self, extra="", metrics_port=True, db=None):
        lines = [
            'log_level = "INFO"',
            'host = "127.0.0.1"',
            "port = %d" % self.api_port,
            "timeout_connect = 2",
            "timeout_read = 10",
            'http_origin = "*"',
            "[metrics]",
        ]
        if metrics_port:
            lines.append("port = %d" % self.metrics_port)
        lines += ["[db]", db or 'uri = "sqlite://%s"' % self.db_path, extra]
        path = os.path.join(self.tmp.name, "config.toml")
        with open(path, "w") as f:
            f.write("\n".join(lines) + "\n")

        proc = await asyncio.create_subprocess_exec(
            sys.executable, "-m", "llmproxy", "-c", path, cwd=REPO,
            stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.STDOUT,
            preexec_fn=_default_sigint)
        self.addAsyncCleanup(self.kill, proc)
        return proc

    async def kill(self, proc):
        if proc.returncode is None:
            proc.kill()
            await proc.wait()

    async def wait_up(self, proc, port, path):
        for _ in range(150):
            if proc.returncode is not None:
                break
            try:
                status, _, _ = await _get(port, path)
                if status == 200:
                    return
            except aiohttp.ClientConnectionError:
                pass
            await asyncio.sleep(0.1)
        out = (await proc.stdout.read()).decode() if proc.returncode is not \
            None else ""
        self.fail("proxy not up on port %d: %s" % (port, out))

    async def stop(self, proc):
        proc.send_signal(signal.SIGTERM)
        out, _ = await asyncio.wait_for(proc.communicate(), 20)
        return out.decode()

    async def test_sigterm_drains_api_then_closes_metrics_port(self):
        backend = aiohttp.test_utils.TestServer(mockbackend.create_app())
        await backend.start_server()
        self.addAsyncCleanup(backend.close)

        proc = await self.start(extra="\n".join([
            "[backends.mymodel]",
            'url = "http://127.0.0.1:%d"' % backend.port,
            'token = "mybackendtoken"',
            'device = "none"',
            'type = "chat"',
        ]))
        await self.wait_up(proc, self.metrics_port, "/metrics")
        await self.wait_up(proc, self.api_port, "/readyz")

        with sqlite3.connect(self.db_path) as db:
            db.execute("INSERT INTO api_key (id, secret, type) "
                "VALUES ('u1', ?, 'LLM')",
                (hashlib.sha256(b"synthetic-key").hexdigest(),))

        async def slow_request():
            async with aiohttp.ClientSession() as s:
                async with s.post(
                        "http://127.0.0.1:%d/v1/chat/completions" %
                        self.api_port,
                        headers={"Authorization": "Bearer synthetic-key"},
                        json={"model": "mymodel", "_trigger_error": "slow",
                            "messages": [{"role": "user", "content": "hi"}]},
                        ) as res:
                    return res.status, await res.json()

        task = asyncio.create_task(slow_request())
        # The metrics listener shows the API request in flight.
        for _ in range(100):
            _, _, text = await _get(self.metrics_port)
            if _value(text, "llmproxy_active_requests") == 1:
                break
            await asyncio.sleep(0.02)
        else:
            self.fail("in-flight API request not visible on metrics port")

        proc.send_signal(signal.SIGTERM)
        await asyncio.sleep(0.3)
        # Draining: the API port is closed to new connections, the metrics
        # port still answers.
        self.assertTrue(_refuses(self.api_port))
        status, _, _ = await _get(self.metrics_port)
        self.assertEqual(status, 200)

        status, body = await task
        self.assertEqual(status, 200)
        self.assertIn("choices", body)

        out, _ = await asyncio.wait_for(proc.communicate(), 20)
        out = out.decode()
        self.assertEqual(proc.returncode, 0, out)
        self.assertTrue(_refuses(self.metrics_port))
        self.assertTrue(_bindable(self.metrics_port))
        self.assertTrue(_bindable(self.api_port))
        self.assertNotIn("on the API listener", out)
        # API requests are in the access log, scrapes (dozens above) not.
        self.assertIn('"POST /v1/chat/completions HTTP/1.1" 200', out)
        self.assertNotIn('"GET /metrics', out)

        # The drained request was billed.
        with sqlite3.connect(self.db_path) as db:
            rows = db.execute("SELECT count(*) FROM event_oneoff").fetchone()
        self.assertGreater(rows[0], 0)

    @unittest.skipUnless(importlib.util.find_spec("motor"), "needs motor")
    async def test_metrics_served_while_waiting_for_the_database(self):
        # Nothing listens on this port: the proxy keeps retrying the database.
        proc = await self.start(db="\n".join([
            'uri = "mongodb://127.0.0.1:%d/?serverSelectionTimeoutMS=100"' %
                aiohttp.test_utils.unused_port(),
            "startup_timeout = 60",
        ]))
        await self.wait_up(proc, self.metrics_port, "/metrics")
        _, _, text = await _get(self.metrics_port)
        self.assertEqual(_value(text, "llmproxy_db_up"), 0)
        self.assertTrue(_refuses(self.api_port))

        # Ctrl-C while waiting: the listener must not be awaited on from a
        # coroutine that is being closed (GeneratorExit).
        proc.send_signal(signal.SIGINT)
        out, _ = await asyncio.wait_for(proc.communicate(), 20)
        out = out.decode()
        self.assertNotEqual(proc.returncode, 0)
        self.assertIn("KeyboardInterrupt", out)
        self.assertNotIn("GeneratorExit", out)
        self.assertTrue(_bindable(self.metrics_port))

    async def test_busy_metrics_port_fails_startup_clearly(self):
        busy = socket.create_server(("127.0.0.1", self.metrics_port))
        try:
            proc = await self.start()
            out, _ = await asyncio.wait_for(proc.communicate(), 20)
        finally:
            busy.close()
        out = out.decode()
        self.assertEqual(proc.returncode, 1, out)
        self.assertIn("Failed to start the metrics listener: "
            "[metrics] port = %d" % self.metrics_port, out)
        self.assertNotIn("Traceback", out)
        self.assertNotIn("Unclosed", out)
        self.assertTrue(_refuses(self.api_port))

    async def test_compat_mode_warns_and_stops_cleanly(self):
        proc = await self.start(metrics_port=False)
        await self.wait_up(proc, self.api_port, "/metrics")
        out = await self.stop(proc)
        self.assertEqual(proc.returncode, 0, out)
        self.assertIn("WARNING Prometheus metrics are served at /metrics on "
            "the API listener", out)
        self.assertTrue(_bindable(self.api_port))
