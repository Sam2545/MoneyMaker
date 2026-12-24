from moneymaker.venues.tls import ws_ssl, ws_ssl_for


def test_every_wss_connection_shares_one_tls_context():
    """Building a context loads the certificate bundle (about 14 ms on the server); it should
    happen once, and plain ws:// URLs (tests) get none."""
    assert ws_ssl() is ws_ssl() is ws_ssl_for("wss://api.polymarket.us/v1/ws/markets")
    assert ws_ssl_for("ws://127.0.0.1:1234") is None
