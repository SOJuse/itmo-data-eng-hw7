"""Этап 1: батч из silver ДЗ6 - от новых к старым, без повторов описания, первые 150"""
import json

from stream.config import BATCH_FILE, BATCH_SIZE, RESULTS, SILVER, setup_logging
from stream.lake import catalog

log = setup_logging("prepare")

COLUMNS = ["vacancy_id", "published_at", "name", "description", "experience", "schedule"]


def main() -> None:
    silver = catalog().load_table(SILVER)
    log.info("silver snapshot %s", silver.current_snapshot().snapshot_id)
    df = silver.scan(selected_fields=tuple(COLUMNS)).to_pandas()
    log.info("silver rows %d", len(df))

    df = df[df["description"].notna() & (df["description"].str.strip() != "")]
    log.info("with description %d", len(df))
    df = df.sort_values(["published_at", "vacancy_id"], ascending=[False, False], kind="mergesort")
    # «первую» понимаем в том же порядке: остаётся самая новая из одинаковых
    deduped = df.drop_duplicates(subset="description", keep="first")
    log.info("unique descriptions %d (dropped %d)", len(deduped), len(df) - len(deduped))

    batch = deduped.head(BATCH_SIZE)
    log.info(
        "batch %d vacancies, published %s .. %s",
        len(batch), batch["published_at"].min(), batch["published_at"].max(),
    )
    lengths = batch["description"].str.len()
    log.info(
        "description length: median %d, max %d, over 3000 chars %d",
        lengths.median(), lengths.max(), int((lengths > 3000).sum()),
    )

    RESULTS.mkdir(exist_ok=True)
    with BATCH_FILE.open("w", encoding="utf-8") as f:
        for row in batch.itertuples(index=False):
            f.write(json.dumps({
                "vacancy_id": int(row.vacancy_id),
                "published_at": str(row.published_at),
                "name": row.name,
                "description": row.description,
                "experience": row.experience,
                "schedule": row.schedule,
            }, ensure_ascii=False) + "\n")
    log.info("written %s", BATCH_FILE)


if __name__ == "__main__":
    main()
