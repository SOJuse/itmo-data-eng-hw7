"""Скорость и лаг по журналам прогона: сервис модели, приёмник и kafka-consumer-groups"""
import json
import re
from datetime import datetime
from pathlib import Path

from stream.config import RESULTS, setup_logging

log = setup_logging("metrics")
LOGS = Path("logs")
PROCESSED = re.compile(r"^(\S+) decision INFO offset (\d+) vacancy")
STARTED = re.compile(r"^(\S+) decision INFO model ")
SINK = re.compile(r"^(\S+) sink INFO appended (\d+) rows, committed offset (\d+), table rows (\d+)")
LAG = re.compile(r"^(\S+) (\S+) topic (\S+) current (\S+) end (\S+) lag (\S+)")


def ts(value: str) -> datetime:
    return datetime.fromisoformat(value)


def main() -> None:
    decision = (LOGS / "05_decision.log").read_text(encoding="utf-8").splitlines()
    done = [(ts(m[1]), int(m[2])) for line in decision if (m := PROCESSED.match(line))]
    starts = [ts(m[1]) for line in decision if (m := STARTED.match(line))]

    # отрезки работы между запусками сервиса: время простоя в скорость не входит
    segments = []
    for i, start in enumerate(starts):
        end = starts[i + 1] if i + 1 < len(starts) else None
        part = [t for t, _ in done if t >= start and (end is None or t < end)]
        segments.append(part)
    total_s = (done[-1][0] - done[0][0]).total_seconds()
    busy_s = sum((p[-1] - p[0]).total_seconds() for p in segments if len(p) > 1)
    busy_n = sum(len(p) - 1 for p in segments if len(p) > 1)
    offsets = [o for _, o in done]
    log.info("processed %d messages, offsets %d..%d, repeated offsets %d",
             len(done), min(offsets), max(offsets), len(offsets) - len(set(offsets)))
    log.info("service starts %d, segments %s", len(starts), [len(p) for p in segments])
    log.info("wall time %.0f s, %.1f vacancies/min including the stop", total_s, (len(done) - 1) / total_s * 60)
    log.info("working time %.0f s, %.1f vacancies/min without the stop", busy_s, busy_n / busy_s * 60)

    lag_rows = [m.groups() for line in (LOGS / "06_lag.log").read_text(encoding="utf-8").splitlines()
                if (m := LAG.match(line))]
    by_group = {}
    for t, group, _, _, end, lag in lag_rows:
        if lag != "-":
            by_group.setdefault(group, []).append((ts(t), int(lag), int(end)))
    for group, rows in by_group.items():
        lags = [lag for _, lag, _ in rows]
        log.info("%s lag: %d samples, max %d, mean %.1f, last %d", group, len(lags), max(lags), sum(lags) / len(lags),
                 lags[-1])

    # лаг «Kafka минус Iceberg»: сколько вакансий уже в топике, но ещё нет в таблице
    sink = [m.groups() for line in (LOGS / "08_sink.log").read_text(encoding="utf-8").splitlines()
            if (m := SINK.match(line))]
    appends = [(ts(t), int(rows)) for t, _, _, rows in sink]
    vacancies_end = max(end for _, _, end in by_group["decision-service"])
    worst = None
    for t, lag, end in by_group["decision-service"]:
        in_table = max((rows for at, rows in appends if at <= t), default=0)
        gap = vacancies_end - in_table
        if worst is None or gap > worst[1]:
            worst = (t, gap)
    log.info("sink appends %d, rows per append max %d", len(appends),
             max(b - a for (_, a), (_, b) in zip([(None, 0)] + appends, appends)))
    log.info("kafka minus iceberg: max %d at %s, 0 at the end", worst[1], worst[0].isoformat())

    out = RESULTS / "metrics.json"
    out.write_text(json.dumps({
        "processed": len(done),
        "service_starts": len(starts),
        "per_minute_with_stop": round((len(done) - 1) / total_s * 60, 1),
        "per_minute_without_stop": round(busy_n / busy_s * 60, 1),
        "lag": {g: {"max": max(r[1] for r in rows), "last": rows[-1][1]} for g, rows in by_group.items()},
        "kafka_minus_iceberg_max": worst[1],
    }, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    log.info("written %s", out)


if __name__ == "__main__":
    main()
