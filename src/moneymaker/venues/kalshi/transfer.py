"""Moves cash between the owner's own Kalshi exchange shards, for the kalshi-transfer command only.

This module is the only code that can move money, and it can only move it between shards of
the same event-contract account. The trading clients' allowlist refuses its endpoint, and the
executor never imports it.
"""

from __future__ import annotations

import uuid
from decimal import ROUND_DOWN, Decimal
from typing import Any
from urllib.parse import urlparse

import httpx

from moneymaker.config import Settings, get_settings
from moneymaker.venues.kalshi.auth import KalshiSigner

TRANSFER_PATH = "/portfolio/intra_exchange_instance_transfer"
STATUS_PREFIX = "/portfolio/intra_exchange_instance_transfers/"
INSTANCE = "event_contract"
CENTICENTS = Decimal(10000)
MAX_SHARD = 100


class TransferError(Exception):
    """Raised when a transfer request is invalid, refused, or its outcome is unknown."""


def to_centicents(amount: Decimal) -> int:
    """Returns a dollar amount in Kalshi's centicents (1/10,000 dollar).

    Raises ValueError unless the amount is positive and has at most two decimal places.
    """
    if amount <= 0:
        raise ValueError("amount must be positive")
    if amount != amount.quantize(Decimal("0.01"), rounding=ROUND_DOWN):
        raise ValueError("amount must be in whole cents")
    return int(amount * CENTICENTS)


def transfer_body(amount: Decimal, source: int, destination: int, client_id: str) -> dict:
    """Returns the request body for moving amount dollars from shard source to destination."""
    for shard in (source, destination):
        if not 0 <= shard <= MAX_SHARD:
            raise ValueError(f"shard {shard} is outside 0-{MAX_SHARD}")
    if source == destination:
        raise ValueError("source and destination shards are the same")
    return {
        "source": INSTANCE,
        "destination": INSTANCE,
        "amount": to_centicents(amount),
        "source_exchange_shard": source,
        "destination_exchange_shard": destination,
        "client_transfer_id": client_id,
    }


class ShardTransfers:
    """Signed client for creating and reading transfers between the account's own shards."""

    def __init__(self, settings: Settings | None = None) -> None:
        """Creates the HTTP client and signer; raises TransferError without Kalshi keys."""
        s = settings or get_settings()
        if not (s.kalshi_key_id and s.kalshi_private_key_path):
            raise TransferError("Kalshi transfers require KALSHI_KEY_ID and "
                                "KALSHI_PRIVATE_KEY_PATH")
        self.signer = KalshiSigner.from_pem_file(s.kalshi_key_id, s.kalshi_private_key_path)
        self._base_path = urlparse(s.kalshi_rest_url).path
        self._http = httpx.AsyncClient(base_url=s.kalshi_rest_url, timeout=s.order_timeout_s)

    async def _request(self, method: str, path: str, body: dict | None = None) -> httpx.Response:
        """Sends one signed request to the transfer or transfer-status path only."""
        if not (path == TRANSFER_PATH and method == "POST") and not (
            method == "GET" and path.startswith(STATUS_PREFIX)
            and "/" not in path[len(STATUS_PREFIX):]
        ):
            raise TransferError(f"{method} {path} is not a shard transfer request")
        headers = self.signer.headers(method, self._base_path + path)
        return await self._http.request(method, path, json=body, headers=headers)

    async def transfer(self, amount: Decimal, source: int, destination: int) -> str:
        """Moves amount dollars between shards and returns Kalshi's transfer id.

        A timed-out or dropped request is retried once with the same client transfer id, which
        Kalshi rejects with 409 if the first attempt was already accepted. Raises TransferError
        when Kalshi refuses the transfer or its outcome stays unknown.
        """
        client_id = str(uuid.uuid4())
        body = transfer_body(amount, source, destination, client_id)
        for attempt in range(2):
            try:
                resp = await self._request("POST", TRANSFER_PATH, body)
            except (httpx.ConnectError, httpx.ConnectTimeout) as exc:
                if attempt == 0:
                    continue
                raise TransferError(
                    f"could not reach Kalshi: {exc!r}; no transfer was made") from exc
            except httpx.HTTPError as exc:
                if attempt == 0:
                    continue
                raise TransferError(f"no answer from Kalshi ({exc!r}); check the balances "
                                    f"before trying again (client id {client_id})") from exc
            if resp.status_code == 409 and attempt == 1:
                raise TransferError("Kalshi already accepted this transfer on the first try; "
                                    f"check the balances (client id {client_id})")
            if resp.status_code >= 500:
                raise TransferError(f"Kalshi answered {resp.status_code}; the transfer may or "
                                    f"may not have happened, so check the balances before "
                                    f"trying again (client id {client_id})")
            if resp.status_code >= 400:
                raise TransferError(f"Kalshi refused the transfer: {resp.status_code} "
                                    f"{_body(resp)}")
            return resp.json()["transfer_id"]
        raise AssertionError("unreachable")

    async def status(self, transfer_id: str) -> dict[str, Any]:
        """Returns the transfer record, whose status is pending, complete or failed.

        Kalshi answers 404 for about a second after accepting a transfer, before the record
        is readable; that is returned as pending, so callers poll on.
        """
        resp = await self._request("GET", STATUS_PREFIX + transfer_id)
        if resp.status_code == 404:
            return {"transfer_id": transfer_id, "status": "pending"}
        if resp.status_code >= 400:
            raise TransferError(f"could not read transfer {transfer_id}: {resp.status_code}")
        return resp.json()["transfer"]

    async def aclose(self) -> None:
        """Closes the HTTP client."""
        await self._http.aclose()


def _body(resp: httpx.Response) -> Any:
    """Returns a response's JSON body, or its text when it is not JSON."""
    try:
        return resp.json()
    except ValueError:
        return resp.text[:300]
