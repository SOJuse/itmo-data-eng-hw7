"""Сервис 2: вакансия из vacancies -> decision model -> ответ в answers

Offset коммитится только после того, как брокер подтвердил ответ: упадёт сервис раньше - группа
перечитает эту вакансию, а не потеряет её. Повторный ответ отсеивает приёмник
"""
import json
import os
import signal
import time

import httpx
from confluent_kafka import Consumer, Producer

from stream import model, regex_model
from stream.config import (
    GROUP_DECISION, KAFKA_BOOTSTRAP, MODEL, TOPIC_ANSWERS, TOPIC_VACANCIES, now_iso, setup_logging,
)
from stream.schemas import ANSWER_SCHEMA, VACANCY_SCHEMA, validate

log = setup_logging("decision")

# у регулярок ответ мгновенный, пауза нужна, чтобы был виден лаг и было что прервать
REGEX_PAUSE_S = float(os.environ.get("REGEX_PAUSE_S", "1.5"))
CHUNKED = os.environ.get("CHUNKED", "1") == "1"


def main() -> None:
    consumer = Consumer({
        "bootstrap.servers": KAFKA_BOOTSTRAP,
        "group.id": GROUP_DECISION,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
        # модель на CPU или длинное описание в чанках может думать дольше 5 минут по умолчанию
        "max.poll.interval.ms": 600000,
    })
    producer = Producer({"bootstrap.servers": KAFKA_BOOTSTRAP, "acks": "all", "enable.idempotence": True})
    client = httpx.Client()
    use_regex = MODEL == "regex"
    model_name = "regex" if use_regex else MODEL

    stop = False

    def on_term(*_):
        nonlocal stop
        stop = True

    signal.signal(signal.SIGTERM, on_term)

    def on_assign(_, partitions):
        committed = consumer.committed(partitions, timeout=10)
        for p in committed:
            log.info("assigned %s[%d], committed offset %s", p.topic, p.partition, p.offset)

    consumer.subscribe([TOPIC_VACANCIES], on_assign=on_assign)
    log.info("model %s, chunked %s, group %s", model_name, CHUNKED, GROUP_DECISION)
    while not stop:
        msg = consumer.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            log.error("kafka error %s", msg.error())
            continue
        vacancy = validate(json.loads(msg.value()), VACANCY_SCHEMA)
        started = time.monotonic()
        if use_regex:
            result = regex_model.decide(vacancy["name"], vacancy["description"])
            time.sleep(REGEX_PAUSE_S)
        else:
            result = model.decide(client, vacancy["name"], vacancy["description"], chunked=CHUNKED)
        answer = {"vacancy_id": vacancy["vacancy_id"], "model": model_name, "answered_at": now_iso(), **result}
        answer = validate({k: v for k, v in answer.items() if v is not None}, ANSWER_SCHEMA)
        producer.produce(TOPIC_ANSWERS, key=str(answer["vacancy_id"]),
                         value=json.dumps(answer, ensure_ascii=False).encode("utf-8"))
        if producer.flush(30):
            raise RuntimeError(f"брокер не подтвердил ответ на {answer['vacancy_id']}, offset не коммитим")
        consumer.commit(message=msg, asynchronous=False)
        log.info(
            "offset %d vacancy %d -> %s / %s, %d chunks, %.2f s",
            msg.offset(), answer["vacancy_id"], answer["grade"], answer["work_format"],
            answer.get("chunks", 1), time.monotonic() - started,
        )
    consumer.close()
    log.info("stopped")


if __name__ == "__main__":
    main()
