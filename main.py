#!/usr/bin/env python3
"""
JayFilm stream server.

Streams a video posted in a Telegram channel to a web <video> player with
HTTP Range support (seeking), using MTProto (Telethon) logged in as a bot.

Why MTProto and not the Bot API: Bot API getFile cannot download files
larger than 20 MB, so it can never stream a film. MTProto has no such cap.

Secrets come ONLY from environment variables. Nothing secret is ever
logged, returned in a response, or written to disk by this program.
"""
import asyncio
import hmac
import logging
import os
import re
import sys

from aiohttp import web

log = logging.getLogger("jayfilm-stream")

CHUNK = 512 * 1024          # bytes per Telegram request (max useful size)
MAX_CONCURRENT = int(os.environ.get("MAX_CONCURRENT_STREAMS", "8"))
ALLOWED = {
    c.strip().lstrip("@").lower()
    for c in os.environ.get("ALLOWED_CHANNELS", "jayfilm").split(",")
    if c.strip()
}
ACCESS_KEY = os.environ.get("ACCESS_KEY", "").strip()
CHANNEL_RE = re.compile(r"^[A-Za-z][A-Za-z0-9_]{3,31}$")


# ---------------------------------------------------------------- range math
def parse_range(header, size):
    """Parse an HTTP Range header.

    Returns (start, end) inclusive, or None for a full-body request.
    Raises ValueError for an unsatisfiable / malformed range.
    Only a single range is supported (what browsers send for <video>).
    """
    if not header:
        return None
    header = header.strip()
    if not header.lower().startswith("bytes="):
        return None  # unknown unit: ignore, serve full body (RFC 9110)
    spec = header[6:].strip()
    if "," in spec:
        spec = spec.split(",", 1)[0].strip()  # serve first range only
    if "-" not in spec:
        raise ValueError("bad range")
    start_s, end_s = spec.split("-", 1)
    start_s, end_s = start_s.strip(), end_s.strip()
    if size <= 0:
        raise ValueError("empty file")
    if start_s == "":  # suffix range: last N bytes
        if not end_s.isdigit():
            raise ValueError("bad suffix range")
        n = int(end_s)
        if n <= 0:
            raise ValueError("bad suffix range")
        return (max(0, size - n), size - 1)
    if not start_s.isdigit():
        raise ValueError("bad range start")
    start = int(start_s)
    if start >= size:
        raise ValueError("range start beyond end of file")
    if end_s == "":
        end = size - 1
    else:
        if not end_s.isdigit():
            raise ValueError("bad range end")
        end = min(int(end_s), size - 1)
    if end < start:
        raise ValueError("range end before start")
    return (start, end)


def check_key(request):
    if not ACCESS_KEY:
        return True
    given = request.query.get("key", "") or request.headers.get("X-Access-Key", "")
    return hmac.compare_digest(given, ACCESS_KEY)


# ------------------------------------------------------------- telegram side
class Streamer:
    """Owns the Telethon client; reconnects lazily, never leaks secrets."""

    def __init__(self, client_factory=None):
        self._factory = client_factory
        self._client = None
        self._lock = asyncio.Lock()
        self._sem = asyncio.Semaphore(MAX_CONCURRENT)
        self._meta_cache = {}  # (channel, msg_id) -> (size, mime, name)

    def _make_client(self):
        if self._factory is not None:
            return self._factory()
        from telethon import TelegramClient
        from telethon.sessions import StringSession

        api_id = os.environ.get("API_ID", "").strip()
        api_hash = os.environ.get("API_HASH", "").strip()
        token = os.environ.get("BOT_TOKEN", "").strip()
        missing = [n for n, v in
                   (("API_ID", api_id), ("API_HASH", api_hash), ("BOT_TOKEN", token))
                   if not v]
        if missing:
            raise RuntimeError("missing environment variables: " + ", ".join(missing))
        if not api_id.isdigit():
            raise RuntimeError("API_ID must be a number")
        session = StringSession(os.environ.get("SESSION_STRING", "").strip() or None)
        return TelegramClient(
            session, int(api_id), api_hash,
            connection_retries=5, retry_delay=2, auto_reconnect=True,
            request_retries=3, flood_sleep_threshold=60,
        )

    async def client(self):
        async with self._lock:
            if self._client is None:
                self._client = self._make_client()
            if not self._client.is_connected():
                await self._client.connect()
            if not await self._client.is_user_authorized():
                token = os.environ.get("BOT_TOKEN", "").strip()
                if not token:
                    raise RuntimeError("BOT_TOKEN is not set")
                await self._client.sign_in(bot_token=token)
            return self._client

    async def _reset_client(self):
        old, self._client = self._client, None
        if old is not None:
            try:
                await asyncio.wait_for(old.disconnect(), timeout=5)
            except Exception:
                pass

    async def message(self, channel, msg_id):
        for attempt in range(2):
            try:
                client = await asyncio.wait_for(self.client(), timeout=20)
                msg = await asyncio.wait_for(
                    client.get_messages(channel, ids=msg_id), timeout=20)
                break
            except Exception:
                if attempt:
                    raise
                log.warning("telegram lookup stalled, reconnecting")
                await self._reset_client()
        if msg is None or getattr(msg, "media", None) is None:
            return None
        return msg

    @staticmethod
    def media_info(msg):
        doc = getattr(getattr(msg, "media", None), "document", None)
        if doc is None:
            return None
        name = "film.mp4"
        for attr in getattr(doc, "attributes", []) or []:
            fn = getattr(attr, "file_name", None)
            if fn:
                name = fn
                break
        mime = getattr(doc, "mime_type", None) or "video/mp4"
        return int(doc.size), mime, name

    async def iter_bytes(self, msg, start, length):
        """Yield exactly `length` bytes starting at `start`, retrying once
        after a reconnect if Telegram drops the connection mid-stream."""
        sent = 0
        attempts = 0
        while sent < length:
            try:
                client = await asyncio.wait_for(self.client(), timeout=20)
                it = client.iter_download(
                        msg.media, offset=start + sent, request_size=CHUNK).__aiter__()
                while True:
                    try:
                        chunk = await asyncio.wait_for(it.__anext__(), timeout=25)
                    except StopAsyncIteration:
                        break
                    if not chunk:
                        continue
                    if len(chunk) > length - sent:
                        chunk = chunk[: length - sent]
                    sent += len(chunk)
                    yield chunk
                    if sent >= length:
                        break
                if sent < length:
                    # Telegram ended early (file changed/removed): stop cleanly.
                    log.warning("stream ended early: %s/%s bytes", sent, length)
                    return
            except (asyncio.CancelledError, GeneratorExit):
                raise
            except Exception:
                attempts += 1
                if attempts > 2:
                    raise
                await self._reset_client()
                log.warning("stream interrupted after %s bytes, retry %s", sent, attempts)
                await asyncio.sleep(1.5 * attempts)


# ------------------------------------------------------------------- http app
def cors(resp):
    resp.headers["Access-Control-Allow-Origin"] = "*"
    resp.headers["Access-Control-Allow-Methods"] = "GET, HEAD, OPTIONS"
    resp.headers["Access-Control-Allow-Headers"] = "Range, X-Access-Key"
    resp.headers["Access-Control-Expose-Headers"] = (
        "Content-Range, Content-Length, Accept-Ranges")
    return resp


def make_app(streamer=None):
    streamer = streamer or Streamer()
    app = web.Application()

    async def health(request):
        return cors(web.json_response({"ok": True, "service": "jayfilm-stream"}))

    async def resolve(request):
        channel = request.match_info["channel"].lstrip("@")
        msg_id = int(request.match_info["msg_id"])
        if not CHANNEL_RE.match(channel) or channel.lower() not in ALLOWED:
            raise web.HTTPForbidden(text="channel not allowed")
        if not check_key(request):
            raise web.HTTPForbidden(text="bad access key")
        try:
            msg = await streamer.message(channel, msg_id)
        except Exception:
            log.exception("telegram lookup failed")
            raise web.HTTPBadGateway(text="telegram lookup failed")
        if msg is None:
            raise web.HTTPNotFound(text="message not found or has no media")
        info = streamer.media_info(msg)
        if info is None:
            raise web.HTTPUnsupportedMediaType(text="message is not a video/file")
        return msg, info

    async def info(request):
        msg, (size, mime, name) = await resolve(request)
        return cors(web.json_response(
            {"size": size, "mime": mime, "name": name}))

    async def stream(request):
        msg, (size, mime, name) = await resolve(request)
        try:
            rng = parse_range(request.headers.get("Range"), size)
        except ValueError:
            resp = web.Response(status=416, text="range not satisfiable")
            resp.headers["Content-Range"] = f"bytes */{size}"
            return cors(resp)
        start, end = rng if rng else (0, size - 1)
        length = end - start + 1
        headers = {
            "Content-Type": mime,
            "Content-Length": str(length),
            "Accept-Ranges": "bytes",
            "Content-Disposition": f'inline; filename="{name}"',
            "Cache-Control": "private, max-age=3600",
        }
        if rng:
            headers["Content-Range"] = f"bytes {start}-{end}/{size}"
        resp = web.StreamResponse(status=206 if rng else 200, headers=headers)
        cors(resp)
        if request.method == "HEAD":
            await resp.prepare(request)
            return resp
        async with streamer._sem:
            await resp.prepare(request)
            try:
                async for chunk in streamer.iter_bytes(msg, start, length):
                    await resp.write(chunk)
            except (ConnectionResetError, asyncio.CancelledError):
                pass  # viewer closed / seeked away: normal
            except Exception:
                log.exception("stream failed mid-response")
            finally:
                try:
                    await resp.write_eof()
                except Exception:
                    pass
        return resp

    async def options(request):
        return cors(web.Response(status=204))

    app.router.add_get("/", health)
    app.router.add_get("/health", health)
    app.router.add_get("/info/{channel}/{msg_id:\\d+}", info)
    app.router.add_route("GET", "/stream/{channel}/{msg_id:\\d+}", stream)
    app.router.add_route("HEAD", "/stream/{channel}/{msg_id:\\d+}", stream)
    app.router.add_route("OPTIONS", "/{tail:.*}", options)
    return app


def main():
    logging.basicConfig(level=logging.INFO,
                        format="%(asctime)s %(levelname)s %(message)s")
    port = int(os.environ.get("PORT", "7860"))
    # Fail fast with a clear message if secrets are missing (names only,
    # never values).
    streamer = Streamer()
    try:
        streamer._make_client()
    except RuntimeError as e:
        log.error("%s", e)
        log.error("Set them in your hosting Environment Variables. "
                  "Never send them in chat.")
        sys.exit(2)
    log.info("jayfilm-stream listening on port %s (channels: %s)",
             port, ",".join(sorted(ALLOWED)))
    web.run_app(make_app(streamer), host="0.0.0.0", port=port,
                access_log=None)


if __name__ == "__main__":
    main()
