"""Shared configuration, message validation and structured logs."""
from __future__ import annotations

from datetime import datetime, timezone
import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
HW7 = ROOT / "HW7"
CATALOG_DB = ROOT / "HW6/.runtime/catalog.db"
WAREHOUSE = ROOT / "HW6/.runtime/warehouse"
ANSWER_FIELDS = ["vacancy_id", "grade", "work_format", "model", "answered_at"]
GRADES = {"junior", "middle", "senior", "lead", "unknown"}
FORMATS = {"офис", "гибрид", "удалённо", "не указано"}


def now():
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


def log(event, **values):
    print(json.dumps({"at": now(), "event": event, **values}, ensure_ascii=False, default=str), flush=True)


def encode(value):
    return json.dumps(value, ensure_ascii=False, separators=(",", ":")).encode("utf-8")


def catalog(path=CATALOG_DB):
    from pyiceberg.catalog import load_catalog
    path = Path(path).resolve()
    if not path.is_file():
        raise FileNotFoundError(f"HW6 catalog does not exist: {path}")
    return load_catalog("hw6", type="sql", uri="sqlite:///" + str(path), warehouse=WAREHOUSE.as_uri())


def answer_schema():
    from pyiceberg.schema import Schema
    from pyiceberg.types import LongType, NestedField, StringType
    return Schema(NestedField(1, "vacancy_id", LongType(), required=False),
                  *[NestedField(i, field, StringType(), required=False)
                    for i, field in enumerate(ANSWER_FIELDS[1:], 2)])


def arrow_schema():
    import pyarrow as pa
    return pa.schema([pa.field("vacancy_id", pa.int64()),
                      *[pa.field(field, pa.string()) for field in ANSWER_FIELDS[1:]]])


def validate_timestamp(value):
    if not isinstance(value, str):
        raise ValueError("Timestamp must be an ISO 8601 string")
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        raise ValueError("Timestamp must include a timezone")


def validate_vacancy(value):
    if set(value) != {"vacancy_id", "name", "description", "sent_at"}:
        raise ValueError("Vacancy must contain exactly the four schema fields")
    if type(value["vacancy_id"]) is not int:
        raise ValueError("vacancy_id must be an integer")
    if not all(isinstance(value[k], str) for k in ("name", "description")):
        raise ValueError("name and description must be strings")
    validate_timestamp(value["sent_at"])
    return value


def validate_answer(value):
    if set(value) != set(ANSWER_FIELDS):
        raise ValueError("Answer must contain exactly the five schema fields")
    if type(value["vacancy_id"]) is not int:
        raise ValueError("vacancy_id must be an integer")
    if value["grade"] not in GRADES or value["work_format"] not in FORMATS:
        raise ValueError("Answer grade or work_format is outside the schema enum")
    if not isinstance(value["model"], str) or not value["model"]:
        raise ValueError("model must be a nonempty string")
    validate_timestamp(value["answered_at"])
    return value
