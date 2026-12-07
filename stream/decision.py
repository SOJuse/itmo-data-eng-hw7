"""Сервис 2: вакансия из vacancies -> модель на ключевых словах -> ответ в answers

Offset коммитится только после того, как брокер подтвердил ответ: упадёт сервис раньше - группа
перечитает эту вакансию, а не потеряет её. Повторный ответ отсеивает приёмник
"""
import json
import os
import signal
import time

from confluent_kafka import Consumer, Producer

from stream import regex_model
from stream.config import (
    GROUP_DECISION, KAFKA_BOOTSTRAP, TOPIC_ANSWERS, TOPIC_VACANCIES, now_iso, setup_logging,
)
from stream.schemas import ANSWER_SCHEMA, VACANCY_SCHEMA, validate

log = setup_logging("decision")

# у регулярок ответ мгновенный, пауза по карточке нужна, чтобы был виден лаг и было что прервать
PAUSE_S = float(os.environ.get("PAUSE_S", "1.5"))
MODEL_NAME = "regex-keywords-v1"


def main() -> None:
    consumer = Consumer({
        "bootstrap.servers": KAFKA_BOOTSTRAP,
        "group.id": GROUP_DECISION,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    })
    producer = Producer({"bootstrap.servers": KAFKA_BOOTSTRAP, "acks": "all", "enable.idempotence": True})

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
    log.info("model %s, pause %.1f s, group %s", MODEL_NAME, PAUSE_S, GROUP_DECISION)
    while not stop:
        msg = consumer.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            log.error("kafka error %s", msg.error())
            continue
        vacancy = validate(json.loads(msg.value()), VACANCY_SCHEMA)
        started = time.monotonic()
        result = regex_model.decide(vacancy["name"], vacancy["description"])
        time.sleep(PAUSE_S)
        answer = {"vacancy_id": vacancy["vacancy_id"], "model": MODEL_NAME, "answered_at": now_iso(), **result}
        answer = validate(answer, ANSWER_SCHEMA)
        producer.produce(TOPIC_ANSWERS, key=str(answer["vacancy_id"]),
                         value=json.dumps(answer, ensure_ascii=False).encode("utf-8"))
        if producer.flush(30):
            raise RuntimeError(f"брокер не подтвердил ответ на {answer['vacancy_id']}, offset не коммитим")
        consumer.commit(message=msg, asynchronous=False)
        log.info(
            "offset %d vacancy %d -> %s / %s, %.2f s",
            msg.offset(), answer["vacancy_id"], answer["grade"], answer["work_format"],
            time.monotonic() - started,
        )
    consumer.close()
    log.info("stopped")


if __name__ == "__main__":
    main()
