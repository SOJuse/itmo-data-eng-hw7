#!/usr/bin/env bash
# Полный прогон: батч, топики, три сервиса, лаг, остановка сервиса модели на ~75-й вакансии, проверка
# Нужен каталог ДЗ6 (LAKEHOUSE_DIR, по умолчанию ../dz6/warehouse)
set -euo pipefail
cd "$(dirname "$0")/.."
mkdir -p logs results
KILL_AT="${KILL_AT:-75}"
PAUSE_S="${PAUSE_S:-120}"
ts() { TZ=Europe/Moscow date +%Y-%m-%dT%H:%M:%S; }
offset() {
  docker compose exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 \
    --describe --group "$1" 2>/dev/null | awk -v g="$1" '$1==g {print $4 == "-" ? 0 : $4; exit}'
}

# с нуля: Kafka без тома, поэтому down стирает топики и offset групп; таблицу ответов пересоздаёт reset
docker compose down --remove-orphans
docker compose build
docker compose up -d --wait kafka
docker compose run --rm producer python -m stream.reset

docker compose run --rm producer python -m stream.prepare 2>&1 | tee logs/01_prepare.log
docker compose run --rm producer python -m stream.topics 2>&1 | tee logs/02_topics.log

docker compose up -d sink decision
bash scripts/lag_monitor.sh > logs/05_lag.log &
MONITOR=$!
trap 'kill $MONITOR 2>/dev/null || true' EXIT

docker compose run --rm producer 2>&1 | tee logs/03_producer.log

until [ "$(offset decision-service)" -ge "$KILL_AT" ] 2>/dev/null; do sleep 0.5; done
echo "$(ts) kill decision at committed offset $(offset decision-service)" | tee logs/06_failover.log
docker compose kill decision
sleep "$PAUSE_S"
echo "$(ts) offset while stopped $(offset decision-service), start decision" | tee -a logs/06_failover.log
docker compose up -d decision

until [ "$(offset decision-service)" -ge 150 ] && [ "$(offset iceberg-sink)" -ge 150 ] 2>/dev/null; do sleep 2; done
sleep 6
echo "$(ts) all answers written" | tee -a logs/06_failover.log
docker compose stop sink decision
kill $MONITOR

docker compose logs --no-color --no-log-prefix decision > logs/04_decision.log
docker compose logs --no-color --no-log-prefix sink > logs/07_sink.log
docker compose run --rm producer python -m stream.check 2>&1 | tee logs/08_check.log
