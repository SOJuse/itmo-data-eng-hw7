#!/usr/bin/env bash
# Лаг групп каждые 5 с из kafka-consumer-groups.sh, как в карточке: колонка LAG
# Запускается в фоне из run_all.sh, пишет в logs/06_lag.log
set -u
export MSYS_NO_PATHCONV=1
cd "$(dirname "$0")/.."
while true; do
  for group in decision-service iceberg-sink; do
    docker compose exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh \
      --bootstrap-server kafka:9092 --describe --group "$group" 2>/dev/null \
      | awk -v ts="$(TZ=Europe/Moscow date +%Y-%m-%dT%H:%M:%S)" -v g="$group" \
          'NR>1 && $1==g {print ts, g, "topic", $2, "current", $4, "end", $5, "lag", $6}'
  done
  sleep 5
done
