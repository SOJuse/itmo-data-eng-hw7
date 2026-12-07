"""Сервис 1: 150 вакансий из батча по одной в топик vacancies"""
import json

from confluent_kafka import Producer

from stream.config import BATCH_FILE, KAFKA_BOOTSTRAP, TOPIC_VACANCIES, now_iso, setup_logging
from stream.schemas import VACANCY_SCHEMA, validate

log = setup_logging("producer")


def main() -> None:
    producer = Producer({
        "bootstrap.servers": KAFKA_BOOTSTRAP,
        # брокер подтверждает запись, а повтор отправки внутри клиента не создаёт дубль
        "acks": "all",
        "enable.idempotence": True,
    })
    failed = []

    def on_delivery(err, msg):
        if err is not None:
            failed.append((msg.key(), err))

    sent = 0
    with BATCH_FILE.open(encoding="utf-8") as f:
        for line in f:
            row = json.loads(line)
            message = validate({
                "vacancy_id": row["vacancy_id"],
                "name": row["name"],
                "description": row["description"],
                "sent_at": now_iso(),
            }, VACANCY_SCHEMA)
            producer.produce(
                TOPIC_VACANCIES,
                key=str(message["vacancy_id"]),
                value=json.dumps(message, ensure_ascii=False).encode("utf-8"),
                on_delivery=on_delivery,
            )
            producer.poll(0)
            sent += 1
    producer.flush(30)
    if failed:
        raise RuntimeError(f"не доставлено {len(failed)}: {failed[:3]}")
    log.info("sent %d vacancies to %s", sent, TOPIC_VACANCIES)


if __name__ == "__main__":
    main()
