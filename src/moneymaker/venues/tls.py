"""One TLS context for every websocket connection.

websockets.connect builds a new default SSL context per connection when given none, and
loading the system certificate bundle into it took about 13 ms of the trading loop each
time (py-spy on the server, 2026-12-24): three at once when the next window's books were
subscribed, one at every venue reconnect. A context can be shared by any number of
connections; it is built once, when a client is created.
"""
from __future__ import annotations

import functools
import ssl


@functools.cache
def ws_ssl() -> ssl.SSLContext:
    """Returns the shared client TLS context (system certificates, hostname checks on)."""
    return ssl.create_default_context()


def ws_ssl_for(url: str) -> ssl.SSLContext | None:
    """Returns the shared context for a wss:// URL, None for a plain ws:// one."""
    return ws_ssl() if url.startswith("wss://") else None
