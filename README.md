# ДЗ7 - потоковый конвейер Kafka → модель → Iceberg, вариант 8 (Frontend)

Ларкин Григорий, ИИИ-3-ИнжДан-1-5 (на портале 5-15)

Отчёт: `report/DZ7_Larkin.pdf` (исходник `report/DZ7_Larkin.html`, PDF собирается через Edge: `py report/build.py report/DZ7_Larkin.html`)
Таблица ответов: `results/answers.csv`, журналы прогона: `logs/`, схемы сообщений: `results/schemas/`

## Запуск

Нужен Docker и каталог Iceberg из ДЗ6 (`warehouse/` с `catalog.db` и слоем silver)
По умолчанию берётся `../dz6/warehouse`, другой путь - через `LAKEHOUSE_DIR`
Каталог монтируется в контейнеры как `/work/warehouse`, как и в ДЗ6, поэтому пути в его метаданных совпадают

```bash
bash scripts/run_all.sh                                   # каталог ДЗ6 в ../dz6/warehouse
LAKEHOUSE_DIR=/путь/к/dz6/warehouse bash scripts/run_all.sh
```

Скрипт пересоздаёт Kafka и таблицу ответов, готовит батч, запускает три сервиса, на 75-й вакансии принудительно останавливает сервис модели на 2 минуты и в конце проверяет таблицу, около 7 минут

По шагам

```bash
docker compose up -d --wait kafka
docker compose run --rm producer python -m stream.reset       # пустая таблица stream.vacancy_answers в каталоге ДЗ6
docker compose run --rm producer python -m stream.prepare     # этап 1: 150 вакансий из silver -> results/batch.jsonl
docker compose run --rm producer python -m stream.experiment  # эксперимент со словарями на том же батче
docker compose run --rm producer python -m stream.topics      # этап 2: топики vacancies и answers, схемы
docker compose up -d sink decision                            # сервисы 2 и 3
docker compose run --rm producer                              # сервис 1: 150 вакансий в vacancies
bash scripts/lag_monitor.sh                                   # лаг групп раз в 5 с
docker compose run --rm producer python -m stream.check       # этап 5: дубли, пропуски, results/answers.csv
docker compose run --rm producer python -m stream.metrics     # скорость и лаг по журналам logs/
```

## Что где

| файл | что делает |
|---|---|
| `compose.yaml` | Kafka 4.3.2 в одном контейнере (KRaft, без ZooKeeper) и три сервиса на одном образе |
| `stream/prepare.py` | батч: от новых к старым, при равной дате vacancy_id по убыванию, без повторов описания, первые 150 |
| `stream/schemas.py` | JSON Schema обоих топиков и проверка каждого сообщения перед отправкой |
| `stream/topics.py` | топики с одной партицией и бессрочным хранением |
| `stream/producer.py` | сервис 1, отправка по одной, `acks=all` и идемпотентный продюсер |
| `stream/regex_model.py` | модель на ключевых словах: основы слов, синонимы, отрицания, пять вариантов для эксперимента |
| `stream/decision.py` | сервис 2, группа `decision-service`, пауза 1.5 с на вакансию, коммит offset после подтверждения ответа |
| `stream/sink.py` | сервис 3, группа `iceberg-sink`, пачками в Iceberg, коммит offset после записи, отсев повторов по vacancy_id |
| `stream/check.py` | итоговая проверка и выгрузка таблицы |
| `stream/experiment.py` | сравнение вариантов словарей с полями hh «опыт» и «график» |
| `stream/metrics.py` | скорость без остановки и с ней, лаг обеих групп, «Kafka минус Iceberg» по журналам |
| `scripts/lag_monitor.sh` | `kafka-consumer-groups.sh --describe` для обеих групп |

## Решения

| что | почему |
|---|---|
| сервис на регулярках вместо LLM | образ Ollama весит 3.3 ГБ, модель d3 ещё 2.7-4.5 ГБ, а Docker Hub на этом подключении отдавал около 100 КБ/с: скачивание заняло бы много часов, а карточка разрешает регулярки при нехватке ресурсов |
| пауза 1.5 с на вакансию | по карточке: без неё 150 вакансий проходят мгновенно, и нет ни лага, ни момента для остановки |
| одна партиция в каждом топике | сервис модели один, а порядок «от новых к старым» сохраняется целиком |
| offset коммитится вручную после ответа | at-least-once: упадёт сервис до коммита - вакансия будет прочитана снова, а не потеряна |
| приёмник отсеивает повтор по vacancy_id | повторная обработка после падения даёт второй ответ на ту же вакансию, в таблице он не нужен |
| каталог ДЗ6, namespace `stream` | по карточке таблица ответов лежит в том же каталоге, что silver и gold |
| свои поля `grade_evidence`, `format_evidence` | по какому слову принято решение, чтобы ответ можно было проверить глазами |
