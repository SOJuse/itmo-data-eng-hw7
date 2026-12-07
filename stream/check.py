"""Этап 5: в Iceberg ровно отправленные вакансии, без дублей и пропусков; таблица ответов в файл"""
import json
from datetime import datetime

from stream.config import ANSWERS_TABLE, BATCH_FILE, RESULTS, setup_logging
from stream.lake import catalog

log = setup_logging("check")


def main() -> None:
    sent = [json.loads(line) for line in BATCH_FILE.open(encoding="utf-8")]
    sent_ids = {row["vacancy_id"] for row in sent}
    table = catalog().load_table(ANSWERS_TABLE)
    df = table.scan().to_pandas()

    duplicates = df[df.duplicated("vacancy_id", keep=False)]
    missing = sent_ids - set(df["vacancy_id"])
    extra = set(df["vacancy_id"]) - sent_ids
    log.info("sent %d, rows in %s %d", len(sent_ids), ANSWERS_TABLE, len(df))
    log.info("duplicates by vacancy_id %d, missing %d, not from batch %d", len(duplicates), len(missing), len(extra))
    log.info("snapshots %d", len(table.history()))

    times = sorted(datetime.fromisoformat(t) for t in df["answered_at"])
    minutes = (times[-1] - times[0]).total_seconds() / 60
    log.info("answered %s .. %s, %.2f min, %.1f vacancies/min", times[0], times[-1], minutes, (len(times) - 1) / minutes)

    for column in ("grade", "work_format", "model"):
        counts = df[column].value_counts()
        log.info("%s: %s", column, ", ".join(f"{k} {v}" for k, v in counts.items()))

    out = RESULTS / "answers.csv"
    df.sort_values("answered_at").to_csv(out, index=False)
    log.info("exported %s", out)
    if len(duplicates) or missing or extra:
        raise SystemExit("таблица ответов не сходится с батчем")


if __name__ == "__main__":
    main()
