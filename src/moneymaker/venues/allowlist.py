from __future__ import annotations

import re
from collections.abc import Iterable
from dataclasses import dataclass

FORBIDDEN_WORDS = (
    "transfer", "withdraw", "deposit", "subaccount", "api_key", "api-key", "apikey",
    "cash", "funding", "payment", "bank",
)


class ForbiddenEndpoint(Exception):
    """Raised before signing a request to an endpoint that is not on the venue's allowlist."""


@dataclass(frozen=True)
class Endpoint:
    """One allowed HTTP method and path template, where {name} matches one path segment."""

    method: str
    template: str

    @property
    def pattern(self) -> re.Pattern[str]:
        """Returns the template as an anchored regex matching one segment per placeholder."""
        regex = re.sub(r"\\{[a-z_]+\\}", "[^/]+", re.escape(self.template))
        return re.compile(f"^{regex}$")


class Allowlist:
    """The only method + path pairs a venue client may send authenticated requests to."""

    def __init__(self, venue: str, endpoints: Iterable[Endpoint]) -> None:
        """Stores the endpoints and fails if any of them names money movement or keys."""
        self.venue = venue
        self.endpoints = tuple(endpoints)
        for e in self.endpoints:
            lowered = e.template.lower()
            bad = [w for w in FORBIDDEN_WORDS if w in lowered]
            if bad:
                raise ValueError(f"{venue} allowlist entry {e.template} names {bad}")

    def allows(self, method: str, path: str) -> bool:
        """Returns True when method and path match an allowed endpoint."""
        path = path.split("?", 1)[0]
        return any(
            e.method == method.upper() and e.pattern.match(path) for e in self.endpoints
        )

    def check(self, method: str, path: str) -> None:
        """Raises ForbiddenEndpoint unless method and path match an allowed endpoint."""
        if not self.allows(method, path):
            raise ForbiddenEndpoint(f"{self.venue}: {method.upper()} {path} is not allowlisted")
