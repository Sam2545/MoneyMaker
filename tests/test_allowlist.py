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


def test_kalshi_writes_are_only_order_create_and_cancel():
    """Every non-GET Kalshi endpoint should be order create or cancel, nothing else."""
    writes = {(e.method, e.template) for e in KALSHI.endpoints if e.method != "GET"}
    assert writes == {("POST", "/portfolio/events/orders"),
                      ("DELETE", "/portfolio/events/orders/{order_id}")}


@pytest.mark.parametrize(
    "template", ["/portfolio/transfer", "/v1/withdrawals", "/portfolio/subaccounts", "/api_keys"]
)
def test_allowlist_rejects_money_movement_entries(template):
    """When an entry names money movement or API keys, building the allowlist should fail."""
    with pytest.raises(ValueError):
        Allowlist("x", [Endpoint("POST", template)])


PM_MONEY_MOVEMENT = [
    ("POST", "/v1/aeropay/deposits"),
    ("POST", "/v1/checkout/deposits"),
    ("POST", "/polymarket.us.cashmovement.v1.CashMovementService/CreateCashMovement"),
    ("POST", "/v1/order/abc/modify"),
    ("POST", "/v1/orders/close-position"),
]


@pytest.mark.parametrize(("method", "path"), PM_MONEY_MOVEMENT)
def test_pm_refuses_money_movement_and_order_writes(method, path):
    """When asked for a deposit, cash movement or an unlisted order write, it should refuse."""
    from moneymaker.venues.polymarket_us.client import ALLOWLIST as PM

    assert not PM.allows(method, path)


def test_pm_writes_are_only_order_create_and_cancel():
    """Every non-GET PM endpoint should be order create or cancel, nothing else."""
    from moneymaker.venues.polymarket_us.client import ALLOWLIST as PM

    writes = {(e.method, e.template) for e in PM.endpoints if e.method != "GET"}
    assert writes == {("POST", "/v1/orders"), ("POST", "/v2/orders"),
                      ("POST", "/v1/order/{order_id}/cancel")}
    assert PM.allows("GET", "/v1/order/E16HN8JG15P1")
