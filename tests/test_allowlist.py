import pytest

from moneymaker.venues.allowlist import Allowlist, Endpoint, ForbiddenEndpoint
from moneymaker.venues.kalshi.client import ALLOWLIST as KALSHI

MONEY_MOVEMENT = [
    ("POST", "/portfolio/intra_exchange_instance_transfer"),
    ("POST", "/portfolio/subaccounts"),
    ("POST", "/portfolio/subaccounts/transfer"),
    ("PUT", "/portfolio/target_balance_allocation"),
    ("POST", "/margin/settlement_balance_withdrawal"),
    ("POST", "/api_keys"),
    ("POST", "/api_keys/generate"),
    ("DELETE", "/api_keys/abc"),
    ("GET", "/portfolio/deposits"),
    ("GET", "/portfolio/withdrawals"),
]


@pytest.mark.parametrize(("method", "path"), MONEY_MOVEMENT)
def test_kalshi_refuses_money_movement_and_key_endpoints(method, path):
    """When asked for a money-movement, subaccount or API-key endpoint, it should refuse."""
    assert not KALSHI.allows(method, path)
    with pytest.raises(ForbiddenEndpoint):
        KALSHI.check(method, path)


def test_kalshi_allows_reads_and_matches_one_segment_per_placeholder():
    """When given allowlisted reads, it should allow them; placeholders match one segment only."""
    assert KALSHI.allows("GET", "/portfolio/balance")
    assert KALSHI.allows("get", "/portfolio/orders/abc-123?x=1")
    assert KALSHI.allows("GET", "/markets/KXBTC-26NOV/orderbook")
    assert not KALSHI.allows("POST", "/portfolio/orders")
    assert not KALSHI.allows("GET", "/portfolio/orders/a/b")
    assert not KALSHI.allows("GET", "/markets/a/b/orderbook")


def test_kalshi_allowlist_is_read_only_until_order_writes_are_added():
    """While only the read client exists, every allowed Kalshi endpoint should be a GET."""
    assert {e.method for e in KALSHI.endpoints} == {"GET"}


@pytest.mark.parametrize(
    "template", ["/portfolio/transfer", "/v1/withdrawals", "/portfolio/subaccounts", "/api_keys"]
)
def test_allowlist_rejects_money_movement_entries(template):
    """When an entry names money movement or API keys, building the allowlist should fail."""
    with pytest.raises(ValueError):
        Allowlist("x", [Endpoint("POST", template)])
