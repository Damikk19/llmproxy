"""Prometheus metrics endpoint: exposure and headers.

The metrics carry per-user labels and live traffic: a web page on another
origin must never be able to read them from a visitor's browser.
"""

import os
import tempfile
import warnings

import aiohttp
import aiohttp.test_utils
import aiohttp.web

from llmproxy import auth
from llmproxy.app import create_app

CORS_HEADERS = (
    "Access-Control-Allow-Origin",
    "Access-Control-Allow-Headers",
    "Access-Control-Expose-Headers",
)

ORIGIN = {"Origin": "https://elsewhere.example"}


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


class TestCompatMode(_AppTestCase):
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
