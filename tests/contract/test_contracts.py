import json
from datetime import timedelta
from pathlib import Path

import jsonschema
import pytest

from contracts import Alert, ContractError, DeadLetter, Decision, Label, Transaction
from replay import SAMPLE_FILE, map_row, read_rows

ROOT = Path(__file__).resolve().parents[2]
SCHEMAS = ROOT / "contracts" / "schemas"
EXAMPLES = Path(__file__).with_name("examples")
CLASSES = {
    "transactions": Transaction,
    "decisions": Decision,
    "alerts": Alert,
    "labels": Label,
    "dlq": DeadLetter,
}


def schema(name: str) -> dict:
    return json.loads((SCHEMAS / f"{name}.v1.json").read_text())


@pytest.mark.parametrize("name", CLASSES)
def test_fields_match_schema(name):
    assert CLASSES[name].field_names() == set(schema(name)["properties"])


@pytest.mark.parametrize("name", CLASSES)
def test_example_valid_and_round_trips(name):
    raw = (EXAMPLES / f"{name}.json").read_text()
    jsonschema.validate(json.loads(raw), schema(name))
    msg = CLASSES[name].from_json(raw)
    assert json.loads(msg.to_json()) == json.loads(raw)


def _mutations(example: dict):
    first = next(k for k in example if k != "schema_version")
    yield {**example, "extra": 1}
    yield {k: v for k, v in example.items() if k != first}
    yield {**example, "schema_version": 2}
    yield {**example, first: 123}
    for k in ("event_time", "produced_at", "decided_at", "failed_at"):
        if k in example:
            yield {**example, k: "2019-01-01 00:00:18"}


@pytest.mark.parametrize("name", CLASSES)
def test_invalid_rejected_by_both(name):
    example = json.loads((EXAMPLES / f"{name}.json").read_text())
    for bad in _mutations(example):
        with pytest.raises(jsonschema.ValidationError):
            jsonschema.validate(bad, schema(name))
        with pytest.raises(ContractError):
            CLASSES[name].from_json(json.dumps(bad))


def test_garbage_rejected():
    for raw in [b"{not json", b"[]", b"\xff\xfe"]:
        with pytest.raises(ContractError):
            Transaction.from_json(raw)


def test_every_sample_row_maps_to_valid_messages():
    for row in read_rows(SAMPLE_FILE):
        txn, label = map_row(row, b"test-key", timedelta(days=7))
        txn_doc = json.loads(txn.to_json()) | {"produced_at": "2026-11-02T10:00:00.000Z"}
        jsonschema.validate(txn_doc, schema("transactions"))
        jsonschema.validate(json.loads(label.to_json()), schema("labels"))
