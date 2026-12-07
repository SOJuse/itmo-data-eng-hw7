"""Сервис 3: ответы из топика answers дописываются в Iceberg, offset коммитится только после записи"""
import json
import signal
import time

import pyarrow as pa
from confluent_kafka import Consumer

from stream.config import GROUP_SINK, KAFKA_BOOTSTRAP, TOPIC_ANSWERS, setup_logging
from stream.lake import answers_table, catalog
from stream.schemas import ANSWER_SCHEMA, validate

log = setup_logging("sink")

BATCH_MAX = 20
BATCH_WAIT_S = 3.0


def main() -> None:
    table = answers_table(catalog())
    arrow_schema = table.schema().as_arrow()
    # ответ на одну вакансию может прийти дважды: сервис модели упал после отправки ответа,
    # но до коммита своего offset. Таблица - единственная правда о том, что уже записано
    written = set(table.scan(selected_fields=("vacancy_id",)).to_arrow()["vacancy_id"].to_pylist())
    log.info("table %s has %d rows on start", table.name(), len(written))

    consumer = Consumer({
        "bootstrap.servers": KAFKA_BOOTSTRAP,
        "group.id": GROUP_SINK,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    })
    consumer.subscribe([TOPIC_ANSWERS])
    stop = False

    def on_term(*_):
        nonlocal stop
        stop = True

    signal.signal(signal.SIGTERM, on_term)
    pending, rows, started = [], [], time.monotonic()
    while not stop:
        msg = consumer.poll(1.0)
        if msg is not None:
            if msg.error():
                log.error("kafka error %s", msg.error())
                continue
            pending.append(msg)
            answer = validate(json.loads(msg.value()), ANSWER_SCHEMA)
            if answer["vacancy_id"] in written or any(r["vacancy_id"] == answer["vacancy_id"] for r in rows):
                log.warning("duplicate answer for %s at offset %d, skipped", answer["vacancy_id"], msg.offset())
            else:
                rows.append(answer)
        flush_now = len(pending) >= BATCH_MAX or (pending and time.monotonic() - started >= BATCH_WAIT_S)
        if flush_now:
            if rows:
                table.append(pa.Table.from_pylist(rows, schema=arrow_schema))
                written.update(r["vacancy_id"] for r in rows)
            consumer.commit(asynchronous=False)
            log.info(
                "appended %d rows, committed offset %d, table rows %d",
                len(rows), pending[-1].offset() + 1, len(written),
            )
            pending, rows = [], []
        if not pending:
            started = time.monotonic()
    consumer.close()
    log.info("stopped")


if __name__ == "__main__":
    main()
