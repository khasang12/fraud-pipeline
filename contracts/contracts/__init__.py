"""Message contracts shared by the generator, the Flink job and the tests.

Standard library only: the Flink image and the generator import it without extra deps.
`from_json` does strict, cheap checks instead of full JSON Schema validation, because
running jsonschema per message is too slow inside PyFlink at 10k events/s. The contract
tests keep these classes and `contracts/schemas/*.json` in agreement.
"""

from __future__ import annotations

import json
import re
from collections.abc import Callable
from dataclasses import dataclass, fields
from datetime import UTC, datetime
from typing import Any, ClassVar, Self

__all__ = [
    "Alert",
    "ContractError",
    "Decision",
    "DeadLetter",
    "Label",
    "Transaction",
    "iso",
    "now_iso",
    "parse_iso",
]

TOPICS = {
    "transactions": "transactions.v1",
    "decisions": "decisions.v1",
    "alerts": "alerts.v1",
    "labels": "labels.v1",
    "dlq": "dlq.v1",
}

_TS = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z$")
_AMOUNT = re.compile(r"^-?\d+\.\d{2}$")
_RAW_LIMIT = 10_000


class ContractError(ValueError):
    pass


def iso(dt: datetime) -> str:
    return dt.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%S.") + f"{dt.microsecond // 1000:03d}Z"


def now_iso() -> str:
    return iso(datetime.now(UTC))


def parse_iso(value: str) -> datetime:
    return datetime.strptime(value, "%Y-%m-%dT%H:%M:%S.%f%z")


Check = Callable[[Any], bool]


def _str(v: Any) -> bool:
    return isinstance(v, str) and v != ""


def _ts(v: Any) -> bool:
    return isinstance(v, str) and _TS.match(v) is not None


def _num(v: Any) -> bool:
    return isinstance(v, int | float) and not isinstance(v, bool)


def _one_of(*allowed: str) -> Check:
    return lambda v: v in allowed


class _Message:
    _checks: ClassVar[dict[str, Check]]

    @classmethod
    def from_json(cls, raw: str | bytes) -> Self:
        try:
            data = json.loads(raw)
        except (ValueError, UnicodeDecodeError) as e:
            raise ContractError(f"invalid JSON: {e}") from e
        if not isinstance(data, dict):
            raise ContractError("message must be a JSON object")
        if data.get("schema_version") != 1 or isinstance(data.get("schema_version"), bool):
            raise ContractError("schema_version must be 1")
        expected = set(cls._checks) | {"schema_version"}
        if missing := expected - data.keys():
            raise ContractError(f"missing fields: {sorted(missing)}")
        if extra := data.keys() - expected:
            raise ContractError(f"unknown fields: {sorted(extra)}")
        for name, check in cls._checks.items():
            if not check(data[name]):
                raise ContractError(f"invalid {name}: {data[name]!r}")
        return cls(**data)

    def to_json(self) -> str:
        # Shallow on purpose: asdict() deep-copies every field and was ~40% of generator CPU.
        # Fields are JSON values (no nested dataclasses), so the output is identical.
        data = {f.name: getattr(self, f.name) for f in fields(self)}  # type: ignore[arg-type]
        return json.dumps(data, separators=(",", ":"))

    @classmethod
    def field_names(cls) -> set[str]:
        return {f.name for f in fields(cls)}  # type: ignore[arg-type]


@dataclass(frozen=True)
class Transaction(_Message):
    transaction_id: str
    card_id: str
    event_time: str
    amount: str
    currency: str
    merchant_id: str
    category: str
    channel: str
    lat: float
    lon: float
    produced_at: str
    schema_version: int = 1

    _checks: ClassVar[dict[str, Check]] = {
        "transaction_id": _str,
        "card_id": _str,
        "event_time": _ts,
        "amount": lambda v: isinstance(v, str) and _AMOUNT.match(v) is not None,
        "currency": lambda v: isinstance(v, str) and len(v) == 3,
        "merchant_id": _str,
        "category": _str,
        "channel": _one_of("card_present", "online"),
        "lat": lambda v: _num(v) and -90 <= v <= 90,
        "lon": lambda v: _num(v) and -180 <= v <= 180,
        "produced_at": _ts,
    }


@dataclass(frozen=True)
class Decision(_Message):
    transaction_id: str
    card_id: str
    decision: str
    score: float
    reasons: list[str]
    model_version: str
    event_time: str
    decided_at: str
    schema_version: int = 1

    _checks: ClassVar[dict[str, Check]] = {
        "transaction_id": _str,
        "card_id": _str,
        "decision": _one_of("approve", "review", "decline"),
        "score": lambda v: _num(v) and 0 <= v <= 1,
        "reasons": lambda v: isinstance(v, list) and all(_str(r) for r in v),
        "model_version": _str,
        "event_time": _ts,
        "decided_at": _ts,
    }


@dataclass(frozen=True)
class Alert(_Message):
    alert_id: str
    transaction_id: str
    card_id: str
    rule: str
    details: dict[str, Any]
    event_time: str
    created_at: str
    schema_version: int = 1

    _checks: ClassVar[dict[str, Check]] = {
        "alert_id": _str,
        "transaction_id": _str,
        "card_id": _str,
        "rule": _one_of("VELOCITY", "IMPOSSIBLE_TRAVEL", "BLACKLIST", "MODEL"),
        "details": lambda v: isinstance(v, dict),
        "event_time": _ts,
        "created_at": _ts,
    }


@dataclass(frozen=True)
class Label(_Message):
    transaction_id: str
    card_id: str
    is_fraud: bool
    event_time: str
    label_time: str
    schema_version: int = 1

    _checks: ClassVar[dict[str, Check]] = {
        "transaction_id": _str,
        "card_id": _str,
        "is_fraud": lambda v: isinstance(v, bool),
        "event_time": _ts,
        "label_time": _ts,
    }


@dataclass(frozen=True)
class DeadLetter(_Message):
    source_topic: str
    raw: str
    error: str
    failed_at: str
    service: str
    schema_version: int = 1

    _checks: ClassVar[dict[str, Check]] = {
        "source_topic": _str,
        "raw": lambda v: isinstance(v, str) and len(v) <= _RAW_LIMIT,
        "error": _str,
        "failed_at": _ts,
        "service": _str,
    }

    @classmethod
    def of(cls, source_topic: str, raw: str | bytes, error: str, service: str) -> DeadLetter:
        text = raw.decode("utf-8", "replace") if isinstance(raw, bytes) else raw
        return cls(source_topic, text[:_RAW_LIMIT], error or "unknown error", now_iso(), service)
