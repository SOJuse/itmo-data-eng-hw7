"""Этап 2: два топика и их схемы рядом, в results/schemas"""
import json

from confluent_kafka.admin import AdminClient, NewTopic

from stream.config import KAFKA_BOOTSTRAP, RESULTS, TOPIC_ANSWERS, TOPIC_VACANCIES, setup_logging
from stream.schemas import ANSWER_SCHEMA, VACANCY_SCHEMA

log = setup_logging("topics")

# одна партиция: сервис модели один, а порядок «от новых к старым» сохраняется целиком
# retention -1: сообщения не удаляются ни по времени, ни после прочтения
TOPIC_CONFIG = {"retention.ms": "-1", "cleanup.policy": "delete"}


def main() -> None:
    admin = AdminClient({"bootstrap.servers": KAFKA_BOOTSTRAP})
    existing = set(admin.list_topics(timeout=10).topics)
    new = [
        NewTopic(name, num_partitions=1, replication_factor=1, config=TOPIC_CONFIG)
        for name in (TOPIC_VACANCIES, TOPIC_ANSWERS)
        if name not in existing
    ]
    for name, future in admin.create_topics(new).items():
        future.result()
        log.info("created topic %s", name)
    for name in (TOPIC_VACANCIES, TOPIC_ANSWERS):
        meta = admin.list_topics(topic=name, timeout=10).topics[name]
        log.info("topic %s partitions %d", name, len(meta.partitions))

    folder = RESULTS / "schemas"
    folder.mkdir(parents=True, exist_ok=True)
    for name, schema in ((TOPIC_VACANCIES, VACANCY_SCHEMA), (TOPIC_ANSWERS, ANSWER_SCHEMA)):
        (folder / f"{name}.schema.json").write_text(
            json.dumps(schema, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
        )
    log.info("schemas saved to %s", folder)


if __name__ == "__main__":
    main()
