"""C3 wire messages preserve Spark types and reject malformed input."""
import copy
from datetime import datetime
import json

import pytest
from jsonschema import Draft202012Validator, FormatChecker

from src.common.config import ROOT
from src.common.schemas import EVENT_COLUMNS, EVENT_TYPES


@pytest.fixture
def event():
    return {
        "event_time": "2019-11-01T00:00:00Z", "event_type": "view",
        "product_id": 10001, "category_id": 2053013553056579841,
        "category_code": None, "brand": "Nhãn hàng", "price": 0,
        "user_id": 42, "user_session": "4f8bf65b-10a9-4e05-86c5-77ece2f5a843",
        "event_id": "934c881aab2688799ad6ac0564eaed2d",
        "source_file": "2019-Nov.csv", "produced_at": "2026-12-08T08:00:00+00:00",
    }


@pytest.fixture
def validator():
    schema = json.loads((ROOT / "contracts/event.schema.json").read_text(encoding="utf-8"))
    Draft202012Validator.check_schema(schema)
    checker = FormatChecker()

    @checker.checks("date-time", raises=ValueError)
    def date_time(value):
        if not isinstance(value, str):
            return True
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
        return "T" in value and parsed.utcoffset() is not None

    return Draft202012Validator(schema, format_checker=checker)


def test_c3_declares_all_twelve_columns_as_required(validator):
    schema = validator.schema
    assert len(schema["properties"]) == 12
    assert set(schema["properties"]) == {name for name, _ in EVENT_COLUMNS}
    assert set(schema["required"]) == set(schema["properties"])
    assert schema["properties"]["event_type"]["enum"] == list(EVENT_TYPES)
    assert "DRAFT" not in schema["title"]


def test_valid_utf8_message_preserves_bigint_and_nullable_fields(validator, event):
    event.update(category_code=None, brand=None, user_session=None)
    payload = json.dumps(event, ensure_ascii=False, allow_nan=False).encode("utf-8")
    restored = json.loads(payload)
    validator.validate(restored)
    assert restored["category_id"] == 2053013553056579841
    assert set(restored) == {name for name, _ in EVENT_COLUMNS}


@pytest.mark.parametrize("field", [name for name, _ in EVENT_COLUMNS])
def test_missing_field_is_rejected_even_when_nullable(validator, event, field):
    del event[field]
    assert not validator.is_valid(event)


@pytest.mark.parametrize("field,value", [
    ("event_type", "refund"), ("price", -0.01), ("price", "10"),
    ("product_id", True), ("user_id", 1.5),
    ("category_id", 9223372036854775808), ("product_id", -9223372036854775809),
    ("event_time", "2019-11-01 00:00:00"), ("produced_at", "yesterday"),
    ("user_session", "not-a-uuid"), ("event_id", ""), ("source_file", ""),
])
def test_invalid_field_is_rejected(validator, event, field, value):
    event[field] = value
    assert not validator.is_valid(event)


def test_extra_fields_and_wrong_root_are_rejected(validator, event):
    with_extra = copy.deepcopy(event)
    with_extra["uncontracted"] = 1
    assert not validator.is_valid(with_extra)
    assert not validator.is_valid([event])
