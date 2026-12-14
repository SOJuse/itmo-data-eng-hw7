#!/usr/bin/env bash
# Полный прогон: батч, эксперимент, топики, три сервиса, лаг, остановка сервиса модели: порог offset 72, фактически 80-82, проверка
# Нужен каталог ДЗ6 (LAKEHOUSE_DIR, по умолчанию ../dz6/warehouse)
set -euo pipefail
# Git Bash на Windows превращает /opt/... в путь Windows, а в контейнер нужен путь как есть
export MSYS_NO_PATHCONV=1
cd "$(dirname "$0")/.."
mkdir -p logs results
# offset проверяется через docker exec раз в пару секунд, сервис успевает ещё на несколько вакансий
KILL_AT="${KILL_AT:-72}"
STOPPED_S="${STOPPED_S:-120}"
ts() { TZ=MSK-3 date +%Y-%m-%dT%H:%M:%S; }
offset() {
  docker compose exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 \
    --describe --group "$1" 2>/dev/null | awk -v g="$1" '$1==g {print $4 == "-" ? 0 : $4; exit}'
}
# служебные строки compose о создании контейнеров в журналах не нужны
run() { docker compose run --rm "$@" 2>&1 | grep -v -E '^ (Container|Network) '; }

# с нуля: Kafka без тома, поэтому down стирает топики и offset групп; таблицу ответов пересоздаёт reset
docker compose down --remove-orphans
docker compose build
docker compose up -d --wait kafka
run producer python -m stream.reset | tee logs/00_reset.log

run producer python -m stream.prepare | tee logs/01_prepare.log
run producer python -m stream.experiment | tee logs/02_experiment.log
run producer python -m stream.topics | tee logs/03_topics.log

docker compose up -d sink decision
bash scripts/lag_monitor.sh > logs/06_lag.log &
MONITOR=$!
trap 'kill $MONITOR 2>/dev/null || true' EXIT

run producer | tee logs/04_producer.log

until [ "$(offset decision-service)" -ge "$KILL_AT" ] 2>/dev/null; do sleep 0.5; done
echo "$(ts) committed offset $(offset decision-service), docker compose kill decision" | tee logs/07_failover.log
docker compose kill decision
# вакансия, которую сервис успел закончить, пока шла команда kill, уже закоммичена - смотрим offset после остановки
echo "$(ts) killed, committed offset $(offset decision-service)" | tee -a logs/07_failover.log
sleep "$STOPPED_S"
echo "$(ts) after ${STOPPED_S} s committed offset $(offset decision-service), docker compose up -d decision" \
  | tee -a logs/07_failover.log
docker compose up -d decision

until [ "$(offset decision-service)" -ge 150 ] && [ "$(offset iceberg-sink)" -ge 150 ] 2>/dev/null; do sleep 2; done
sleep 6
echo "$(ts) decision-service and iceberg-sink at offset 150" | tee -a logs/07_failover.log
docker compose stop sink decision
kill $MONITOR

docker compose logs --no-color --no-log-prefix decision > logs/05_decision.log
docker compose logs --no-color --no-log-prefix sink > logs/08_sink.log
run producer python -m stream.check | tee logs/09_check.log
run producer python -m stream.metrics | tee logs/10_metrics.log
