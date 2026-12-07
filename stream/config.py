"""Настройки из окружения и общие мелочи сервисов"""
import logging
import os
from datetime import datetime, timedelta, timezone
from pathlib import Path

KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092")
# Ollama запущена на самой машине (Windows, видеокарта), контейнеры ходят к ней через host.docker.internal
OLLAMA_URL = os.environ.get("OLLAMA_URL", "http://localhost:11434")
# regex - запасной вариант на ключевых словах, остальное - имя decision model в Ollama
MODEL = os.environ.get("MODEL", "laya:322m-multilingual-bf16")
WAREHOUSE = Path(os.environ.get("WAREHOUSE", "../dz6/warehouse")).resolve()

TOPIC_VACANCIES = "vacancies"
TOPIC_ANSWERS = "answers"
GROUP_DECISION = "decision-service"
GROUP_SINK = "iceberg-sink"

SILVER = "silver.frontend_vacancies"
ANSWERS_TABLE = "stream.vacancy_answers"

RESULTS = Path("results")
BATCH_FILE = RESULTS / "batch.jsonl"
BATCH_SIZE = int(os.environ.get("BATCH_SIZE", "150"))

MSK = timezone(timedelta(hours=3))


def now_iso() -> str:
    # формат из карточки: 2026-12-10T19:05:00, московское время без смещения
    return datetime.now(MSK).replace(tzinfo=None).isoformat(timespec="seconds")


def setup_logging(service: str) -> logging.Logger:
    logging.basicConfig(
        level=logging.INFO,
        format=f"%(asctime)s {service} %(levelname)s %(message)s",
        datefmt="%Y-%m-%dT%H:%M:%S",
    )
    logging.Formatter.converter = lambda *_: datetime.now(MSK).timetuple()
    logging.getLogger("httpx").setLevel(logging.WARNING)
    return logging.getLogger(service)
