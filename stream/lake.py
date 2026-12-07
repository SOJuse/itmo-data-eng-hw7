"""Каталог ДЗ6: тот же SQLite и тот же warehouse, таблица ответов ложится рядом с silver и gold"""
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.schema import Schema
from pyiceberg.types import DoubleType, IntegerType, LongType, NestedField, StringType

from stream.config import ANSWERS_TABLE, WAREHOUSE

ANSWERS_SCHEMA = Schema(
    NestedField(1, "vacancy_id", LongType(), required=False),
    NestedField(2, "grade", StringType(), required=False),
    NestedField(3, "work_format", StringType(), required=False),
    NestedField(4, "model", StringType(), required=False),
    NestedField(5, "answered_at", StringType(), required=False),
    NestedField(6, "grade_confidence", DoubleType(), required=False),
    NestedField(7, "format_confidence", DoubleType(), required=False),
    NestedField(8, "chunks", IntegerType(), required=False),
    NestedField(9, "grade_evidence", StringType(), required=False),
    NestedField(10, "format_evidence", StringType(), required=False),
)


def catalog() -> SqlCatalog:
    if not (WAREHOUSE / "catalog.db").exists():
        raise FileNotFoundError(f"нет каталога ДЗ6: {WAREHOUSE / 'catalog.db'}")
    return SqlCatalog("lake", uri=f"sqlite:///{WAREHOUSE / 'catalog.db'}", warehouse=WAREHOUSE.as_uri())


def answers_table(cat: SqlCatalog):
    cat.create_namespace_if_not_exists("stream")
    if cat.table_exists(ANSWERS_TABLE):
        return cat.load_table(ANSWERS_TABLE)
    return cat.create_table(ANSWERS_TABLE, schema=ANSWERS_SCHEMA)
