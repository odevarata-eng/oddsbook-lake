"""Team-code canonicalisation: any known code (nflverse or alias, e.g. Kalshi) -> nflverse code.

Loaded from ``config/team_codes.yaml``. :class:`TeamCodes` can also be built directly (tests use
small synthetic tables to exercise e.g. ambiguous ticker splits).
"""

from __future__ import annotations

import functools
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from pathlib import Path

import yaml

from oddsbook.config import repo_root

DEFAULT_PATH = Path("config/team_codes.yaml")


class UnknownTeamCodeError(KeyError):
    """``code`` is neither a canonical code nor a known alias."""

    def __init__(self, code: str) -> None:
        self.code = code
        super().__init__(code)

    def __str__(self) -> str:
        return f"unknown team code {self.code!r}"


@dataclass(frozen=True)
class TeamCodes:
    codes: frozenset[str]
    aliases: Mapping[str, str] = field(default_factory=dict)
    kalshi: Mapping[str, str] = field(default_factory=dict)
    names: Mapping[str, str] = field(default_factory=dict)

    def __post_init__(self) -> None:
        every = [*self.codes, *self.aliases, *self.aliases.values(), *self.kalshi.items()]
        flat = [c for x in every for c in (x if isinstance(x, tuple) else (x,))]
        bad = [c for c in flat if not isinstance(c, str) or c != c.upper() or not c.isalpha()]
        if bad:
            raise ValueError(
                f"team codes must be upper-case strings; got {bad!r} "
                "(YAML reads a bare NO/ON/Y as a boolean - quote it)"
            )
        for alias, target in self.aliases.items():
            if target not in self.codes:
                raise ValueError(f"alias {alias!r} -> {target!r}: target is not canonical")
            if alias in self.codes:
                raise ValueError(f"alias {alias!r} shadows a canonical code")
        for code, k in self.kalshi.items():
            if code not in self.codes:
                raise ValueError(f"kalshi mapping key {code!r} is not canonical")
            if k != code and self.aliases.get(k) != code:
                raise ValueError(f"kalshi code {k!r} for {code!r} must be an alias of it")

    @classmethod
    def build(
        cls,
        codes: Iterable[str],
        aliases: Mapping[str, str] | None = None,
        kalshi: Mapping[str, str] | None = None,
    ) -> TeamCodes:
        return cls(frozenset(codes), dict(aliases or {}), dict(kalshi or {}))

    @classmethod
    def from_yaml(cls, path: str | Path) -> TeamCodes:
        raw = yaml.safe_load(Path(path).read_text(encoding="utf-8"))
        canonical = raw["canonical"]
        return cls(
            codes=frozenset(canonical),
            aliases=dict(raw.get("aliases") or {}),
            kalshi=dict(raw.get("kalshi") or {}),
            names=dict(canonical) if isinstance(canonical, dict) else {},
        )

    def try_canonical(self, code: str) -> str | None:
        if not isinstance(code, str):
            return None
        code = code.strip().upper()
        if code in self.codes:
            return code
        return self.aliases.get(code)

    def canonical(self, code: str) -> str:
        """nflverse code for ``code`` (canonical or alias); raises :class:`UnknownTeamCodeError`."""
        out = self.try_canonical(code)
        if out is None:
            raise UnknownTeamCodeError(code)
        return out

    def kalshi_code(self, code: str) -> str:
        """Kalshi's code for a team given any known code (``JAX`` -> ``JAC``)."""
        c = self.canonical(code)
        return self.kalshi.get(c, c)


@functools.cache
def default_team_codes() -> TeamCodes:
    return TeamCodes.from_yaml(repo_root() / DEFAULT_PATH)


def canonical(code: str) -> str:
    """Canonical (nflverse) code using ``config/team_codes.yaml``."""
    return default_team_codes().canonical(code)
