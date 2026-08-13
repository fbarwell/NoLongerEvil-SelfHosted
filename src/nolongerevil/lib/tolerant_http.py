"""Tolerate Gen2 firmware-corrupted HTTP request lines.

A corrupted Gen2 bucket key can leak into the HTTP request target:

    GET /nest/transport/v3/device/device.SERIAL ._sync HTTP/1.1

That raw space makes the request line invalid HTTP, so aiohttp rejects it
before routing or middleware can repair it.

This runner percent-encodes those injected spaces before aiohttp parses
the request. aiohttp later decodes %20 back into a normal request.path,
where transport.py can canonicalize the bucket key.
"""

from aiohttp import web
from aiohttp.web_protocol import RequestHandler
from aiohttp.web_server import Server


_METHODS = (
    b"GET",
    b"POST",
    b"PUT",
    b"HEAD",
    b"DELETE",
    b"OPTIONS",
    b"PATCH",
)


def sanitize_request_line(data: bytes) -> bytes:
    """Repair a request target containing firmware-injected raw spaces."""

    if not any(data.startswith(method + b" ") for method in _METHODS):
        return data

    eol = data.find(b"\r\n")
    if eol == -1:
        return data

    line, rest = data[:eol], data[eol:]
    parts = line.split(b" ")

    # Normal HTTP request:
    #
    #     GET /path HTTP/1.1
    #
    # has exactly three tokens. More than three means spaces leaked into
    # the request target.
    if len(parts) <= 3 or not parts[-1].startswith(b"HTTP/"):
        return data

    method = parts[0]
    version = parts[-1]

    # Reassemble the request target, replacing its illegal spaces with %20.
    target = b"%20".join(parts[1:-1])

    return method + b" " + target + b" " + version + rest


class _TolerantRequestHandler(RequestHandler):
    __slots__ = ()

    def data_received(self, data: bytes) -> None:
        super().data_received(sanitize_request_line(data))


class _TolerantServer(Server):
    def __call__(self) -> RequestHandler:
        try:
            return _TolerantRequestHandler(
                self,
                loop=self._loop,
                **self._kwargs,
            )
        except TypeError:
            kwargs = {
                k: v
                for k, v in self._kwargs.items()
                if k in ("debug", "access_log_class")
            }

            return _TolerantRequestHandler(
                self,
                loop=self._loop,
                **kwargs,
            )


class TolerantAppRunner(web.AppRunner):
    """aiohttp runner that repairs corrupted Gen2 request targets."""

    async def _make_server(self) -> Server:
        server = await super()._make_server()
        server.__class__ = _TolerantServer
        return server