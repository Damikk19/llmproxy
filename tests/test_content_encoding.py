"""Request bodies with a Content-Encoding are refused, never decompressed.

No endpoint takes a compressed body. aiohttp would otherwise inflate it in
its HTTP parser, in one piece and before any of the proxy's code (auth,
body limits) runs, so a small compressed request could allocate an
arbitrary amount of memory.
"""

import asyncio
import gzip
import json
import tracemalloc
import zlib
from unittest import mock

import multidict

from llmproxy import auth

from .test_proxy import LLMProxyAppTestCase


# Compresses to roughly 16 KiB; decompressed it would be 16 MiB.
INFLATED_SIZE = 16 * 1024 * 1024


def _bomb(encoding):
    data = b"\0" * INFLATED_SIZE
    if encoding == "gzip":
        return gzip.compress(data, 9)
    return zlib.compress(data, 9)


class TestContentEncoding(LLMProxyAppTestCase):
    AUTH = {"Authorization": "Bearer mytoken"}

    # Every POST route, including the multipart upload routes (exempt from
    # the JSON body cap) and an unknown path.
    POST_PATHS = ("/v1/chat/completions", "/v1/completions",
        "/v1/embeddings", "/v1/messages", "/v1/responses", "/v1/systemone",
        "/v1/decisions", "/v1/web/scrape", "/v1/audio/transcriptions",
        "/v1/files/convert", "/v1/no-such-endpoint")

    CHAT = json.dumps({"model": "mymodel",
        "messages": [{"role": "user", "content": "hi"}]}).encode()

    def _forbid_db(self):
        # The 415 must come before the handler's key lookup: any database
        # access fails the request with a 500 instead.
        auth.flush_cache()
        patcher = mock.patch("llmproxy.auth.get_db",
            side_effect=AssertionError("database touched"))
        patcher.start()
        self.addCleanup(patcher.stop)

    async def _assert_415(self, path, body, headers):
        seen = len(self.backend.app["paths"])
        req = self.client.request("POST", path, data=body, headers=headers)
        async with req as res:
            self.assertEqual(res.status, 415)
            self.assertIn("X-Request-ID", res.headers)
            self.assertEqual(res.headers["Accept-Encoding"], "identity")
            self.assertEqual(res.headers["Connection"], "close")
            self.assertEqual(res.content_type, "application/json")
            data = await res.json()

        if path == "/v1/messages":
            self.assertEqual(data["type"], "error")
            error = data["error"]
        else:
            error = data["error"]
            self.assertEqual(error["code"], "unsupported_content_encoding")
        self.assertEqual(error["type"], "invalid_request_error")
        self.assertIn("Content-Encoding", error["message"])

        self.assertEqual(self.backend.app["paths"][seen:], [])
        self.assertListEqual(await self.get_events(), [])

    async def test_compressed_body_is_415_before_auth(self):
        # With a valid key, an invalid one and none: always 415, never 401,
        # never a database lookup, never a backend request.
        self._forbid_db()
        keys = {"valid key": self.AUTH, "invalid key":
            {"Authorization": "Bearer badtoken"}, "no key": {}}
        for encoding in ("gzip", "deflate"):
            body = _bomb(encoding)
            for key, auth_headers in keys.items():
                for path in self.POST_PATHS:
                    with self.subTest(encoding=encoding, key=key, path=path):
                        await self._assert_415(path, body, {**auth_headers,
                            "Content-Type": "application/json",
                            "Content-Encoding": encoding})

    async def test_compressed_multipart_is_415(self):
        # Upload routes accept multipart, but not compressed.
        self._forbid_db()
        form = (b'--xyz\r\nContent-Disposition: form-data; name="model"\r\n'
            b"\r\nmywhisper\r\n--xyz--\r\n")
        for path in ("/v1/audio/transcriptions", "/v1/files/convert"):
            for encoding, body in (("gzip", gzip.compress(form)),
                    ("deflate", zlib.compress(form))):
                with self.subTest(path=path, encoding=encoding):
                    await self._assert_415(path, body, {**self.AUTH,
                        "Content-Type": "multipart/form-data; boundary=xyz",
                        "Content-Encoding": encoding})

    async def test_content_encoding_variants_are_415(self):
        # Any coding but identity, however it is spelled or listed.
        self._forbid_db()
        body = gzip.compress(self.CHAT)
        variants = [["gzip"], ["GZIP"], ["  gzip\t"], ["deflate"], ["br"],
            ["zstd"], ["compress"], ["x-gzip"], ["no-such-coding"],
            ["gzip, identity"], ["identity, gzip"], ["identity,gzip"],
            [", gzip,"], ["identity", "gzip"], ["gzip", "identity"],
            ["identity", "Deflate"]]
        for values in variants:
            with self.subTest(content_encoding=values):
                headers = multidict.CIMultiDict(self.AUTH)
                headers["Content-Type"] = "application/json"
                for value in values:
                    headers.add("Content-Encoding", value)
                await self._assert_415("/v1/chat/completions", body, headers)

    async def test_identity_body_is_served(self):
        # identity (or no coding at all) is an uncompressed body: served and
        # billed as before.
        variants = [[], ["identity"], ["IDENTITY"], [" identity "],
            ["identity, identity"], ["identity", "Identity"], [""], [","]]
        for values in variants:
            with self.subTest(content_encoding=values):
                headers = multidict.CIMultiDict(self.AUTH)
                headers["Content-Type"] = "application/json"
                for value in values:
                    headers.add("Content-Encoding", value)
                req = self.client.request("POST", "/v1/chat/completions",
                    data=self.CHAT, headers=headers)
                async with req as res:
                    self.assertEqual(res.status, 200)
                    data = await res.json()
                self.assertEqual(data["choices"][0]["message"]["content"],
                    "you said: hi")

        events = await self.get_events()
        self.assertEqual(len(events), 2 * len(variants))

    async def test_bodiless_requests_ignore_content_encoding(self):
        # There is nothing to decode without a body: a stray header on a GET
        # or a CORS preflight must not break it.
        headers = {**self.AUTH, "Content-Encoding": "gzip"}
        async with self.client.get("/v1/models", headers=headers) as res:
            self.assertEqual(res.status, 200)

        req = self.client.request("OPTIONS", "/v1/chat/completions",
            headers={"Origin": "https://example.com",
                "Access-Control-Request-Method": "POST",
                "Content-Encoding": "gzip"})
        async with req as res:
            self.assertEqual(res.status, 200)
            self.assertIn("Access-Control-Allow-Headers", res.headers)

    async def test_415_closes_the_connection(self):
        # The body is never read. The client gets its 415 while it is still
        # sending; the rest of the body is discarded and the connection is
        # closed, not kept alive for another request.
        body = _bomb("deflate")
        head = ("POST /v1/chat/completions HTTP/1.1\r\n"
            "Host: localhost\r\n"
            "Content-Type: application/json\r\n"
            "Content-Encoding: deflate\r\n"
            "Content-Length: %d\r\n\r\n" % len(body)).encode()

        seen = len(self.backend.app["paths"])
        reader, writer = await asyncio.open_connection(self.server.host,
            self.server.port)
        try:
            writer.write(head + body[:1024])
            await writer.drain()
            status = await asyncio.wait_for(reader.readline(), 5)
            self.assertEqual(status.split()[1], b"415")

            writer.write(body[1024:])
            await writer.drain()
            rest = await asyncio.wait_for(reader.read(), 15)
        finally:
            writer.close()

        self.assertIn(b"\r\nConnection: close\r\n", rest)
        # read() returned: the server closed the connection.
        self.assertEqual(self.backend.app["paths"][seen:], [])

    async def test_compressed_body_is_never_inflated(self):
        # Peak Python heap while the server receives a ~16 KiB body that
        # inflates to 16 MiB. tracemalloc sees every bytes object zlib
        # returns, so inflating it (in the parser or while the rest of the
        # body is drained after the 415) shows up as >= 16 MiB.
        for encoding in ("gzip", "deflate"):
            for key, auth_header in (("valid key", "Authorization: Bearer "
                    "mytoken\r\n"), ("no key", "")):
                with self.subTest(encoding=encoding, key=key):
                    body = _bomb(encoding)
                    head = ("POST /v1/chat/completions HTTP/1.1\r\n"
                        "Host: localhost\r\n%s"
                        "Content-Type: application/json\r\n"
                        "Content-Encoding: %s\r\n"
                        "Content-Length: %d\r\n"
                        # The server closes after the whole body has been
                        # consumed, so read() below only returns once the
                        # server is done with it.
                        "Connection: close\r\n\r\n"
                        % (auth_header, encoding, len(body))).encode()

                    seen = len(self.backend.app["paths"])
                    tracemalloc.start()
                    try:
                        reader, writer = await asyncio.open_connection(
                            self.server.host, self.server.port)
                        try:
                            writer.write(head + body)
                            await writer.drain()
                            res = await asyncio.wait_for(reader.read(), 15)
                        finally:
                            writer.close()
                        _, peak = tracemalloc.get_traced_memory()
                    finally:
                        tracemalloc.stop()

                    self.assertTrue(res.startswith(b"HTTP/1.1 415 "), res[:80])
                    self.assertLess(peak, INFLATED_SIZE // 4)
                    self.assertEqual(self.backend.app["paths"][seen:], [])
