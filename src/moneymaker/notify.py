from __future__ import annotations

from base64 import b64encode

import httpx
import structlog

log = structlog.get_logger(__name__)


class Notifier:
    """Sends push notifications to an ntfy topic.

    The topic name is the only credential, so it is never logged.
    """

    def __init__(self, server: str, topic: str, http: httpx.AsyncClient | None = None) -> None:
        """Stores the ntfy server and topic and creates an HTTP client if none is given."""
        self.url = f"{server.rstrip('/')}/{topic}"
        self._http = http or httpx.AsyncClient(timeout=10)

    async def send(self, title: str, body: str, *, tags: str = "", urgent: bool = False,
                   actions: str = "") -> bool:
        """Posts one notification and returns True when ntfy accepted it. actions holds ntfy
        action buttons in its Actions header format (several separated by ";")."""
        headers = {"Title": header_value(title)}
        if tags:
            headers["Tags"] = tags
        if actions:
            headers["Actions"] = actions
        if urgent:
            headers["Priority"] = "high"
        try:
            resp = await self._http.post(self.url, content=body.encode(), headers=headers)
        except httpx.HTTPError as exc:
            log.warning("notify.failed", error=type(exc).__name__)
            return False
        if resp.status_code >= 400:
            log.warning("notify.rejected", status=resp.status_code)
            return False
        return True

    async def aclose(self) -> None:
        """Closes the HTTP client."""
        await self._http.aclose()


def header_value(text: str) -> str:
    """Returns text as is when it is ASCII, else RFC 2047-encoded, which ntfy decodes.

    HTTP headers must be ASCII: a title such as "daily · Dec 14" would otherwise raise
    before the request is sent.
    """
    if text.isascii():
        return text
    return f"=?UTF-8?B?{b64encode(text.encode()).decode()}?="
