"""Перезапуск с нуля: таблица ответов пересоздаётся, остальной каталог ДЗ6 не трогаем"""
from stream.config import ANSWERS_TABLE, setup_logging
from stream.lake import answers_table, catalog

log = setup_logging("reset")


def main() -> None:
    cat = catalog()
    if cat.table_exists(ANSWERS_TABLE):
        cat.purge_table(ANSWERS_TABLE)
        log.info("dropped %s", ANSWERS_TABLE)
    table = answers_table(cat)
    log.info("created %s at %s", table.name(), table.location())


if __name__ == "__main__":
    main()
