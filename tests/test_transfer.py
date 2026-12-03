import ast
import json
from decimal import Decimal as D
from pathlib import Path

import httpx
import pytest
import respx
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

from moneymaker.config import Settings
from moneymaker.venues.kalshi import client as kalshi
from moneymaker.venues.kalshi.auth import KalshiSigner
from moneymaker.venues.kalshi.transfer import (
    TRANSFER_PATH,
    ShardTransfers,
    TransferError,
    to_centicents,
    transfer_body,
)

SRC = Path(__file__).resolve().parents[1] / "src" / "moneymaker"


def mover() -> ShardTransfers:
    """Returns a transfer client with a throwaway signer, bypassing the key file."""
    m = ShardTransfers.__new__(ShardTransfers)
    s = Settings(_env_file=None)
    m.signer = KalshiSigner("kid", Ed25519PrivateKey.generate())
    m._base_path = "/trade-api/v2"
    m._http = httpx.AsyncClient(base_url=s.kalshi_rest_url, timeout=1)
    return m


BASE = Settings(_env_file=None).kalshi_rest_url


def test_amounts_are_sent_in_centicents_and_whole_cents_only():
    """$9.93 should be 99,300 centicents; fractions of a cent and non-positive amounts fail."""
    assert to_centicents(D("9.93")) == 99300
    for bad in ("0", "-1", "1.234"):
        with pytest.raises(ValueError):
            to_centicents(D(bad))


def test_body_stays_inside_the_event_contract_account():
    """Transfers should only move between event-contract shards of the primary account."""
    body = transfer_body(D("5"), 0, 2, "cid")
    assert (body["source"], body["destination"]) == ("event_contract", "event_contract")
    assert (body["source_exchange_shard"], body["destination_exchange_shard"]) == (0, 2)
    assert "source_subaccount" not in body and "destination_subaccount" not in body
    with pytest.raises(ValueError):
        transfer_body(D("5"), 2, 2, "cid")
    with pytest.raises(ValueError):
        transfer_body(D("5"), 0, 101, "cid")


@respx.mock
async def test_transfer_returns_id_and_signs_request():
    """A successful transfer should return Kalshi's id from one signed request."""
    m = mover()
    route = respx.post(f"{BASE}{TRANSFER_PATH}").mock(
        return_value=httpx.Response(200, json={"transfer_id": "t1"}))
    assert await m.transfer(D("9.93"), 0, 2) == "t1"
    req = route.calls[0].request
    assert json.loads(req.content)["amount"] == 99300
    assert "KALSHI-ACCESS-SIGNATURE" in req.headers
    await m.aclose()


@respx.mock
async def test_timeout_is_retried_once_with_the_same_client_id():
    """A timed-out request should be retried with the same id so it cannot happen twice."""
    m = mover()
    route = respx.post(f"{BASE}{TRANSFER_PATH}")
    route.side_effect = [httpx.ReadTimeout("slow"),
                         httpx.Response(200, json={"transfer_id": "t2"})]
    assert await m.transfer(D("1"), 0, 2) == "t2"
    ids = [json.loads(c.request.content)["client_transfer_id"] for c in route.calls]
    assert len(ids) == 2 and ids[0] == ids[1]
    await m.aclose()


@respx.mock
@pytest.mark.parametrize("second", [httpx.Response(409, json={}), httpx.ReadTimeout("slow")])
async def test_unclear_outcomes_tell_you_to_check_balances(second):
    """A 409 on the retry, or a second timeout, should stop and say to check balances."""
    m = mover()
    route = respx.post(f"{BASE}{TRANSFER_PATH}")
    route.side_effect = [httpx.ReadTimeout("slow"), second]
    with pytest.raises(TransferError, match="check the balances"):
        await m.transfer(D("1"), 0, 2)
    await m.aclose()


@respx.mock
async def test_server_error_is_unknown_and_refusal_is_reported():
    """A 5xx should be treated as unknown; a 4xx as a refusal with Kalshi's message."""
    m = mover()
    route = respx.post(f"{BASE}{TRANSFER_PATH}")
    route.side_effect = [httpx.Response(503), httpx.Response(400, json={"error": "no"})]
    with pytest.raises(TransferError, match="may or may not"):
        await m.transfer(D("1"), 0, 2)
    with pytest.raises(TransferError, match="refused"):
        await m.transfer(D("1"), 0, 2)
    await m.aclose()


async def test_transfer_client_sends_nothing_but_transfers():
    """The transfer client should refuse any other path, such as an order or withdrawal."""
    m = mover()
    for method, path in (("POST", "/portfolio/events/orders"),
                         ("POST", "/margin/settlement_balance_withdrawal"),
                         ("GET", "/portfolio/intra_exchange_instance_transfers/a/b")):
        with pytest.raises(TransferError):
            await m._request(method, path)
    await m.aclose()


def test_trading_clients_still_refuse_the_transfer_endpoint():
    """The trading allowlist should keep refusing transfers."""
    assert not kalshi.ALLOWLIST.allows("POST", TRANSFER_PATH)


def imports(path: Path) -> set[str]:
    """Returns the modules a source file imports."""
    tree = ast.parse(path.read_text())
    out = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.ImportFrom) and node.module:
            out.add(node.module)
        elif isinstance(node, ast.Import):
            out.update(a.name for a in node.names)
    return out


def test_only_the_cli_imports_the_transfer_module():
    """No trading, monitoring or execution code should be able to reach the transfer client."""
    users = {p.relative_to(SRC).as_posix() for p in SRC.rglob("*.py")
             if "moneymaker.venues.kalshi.transfer" in imports(p)}
    assert users == {"cli.py"}
