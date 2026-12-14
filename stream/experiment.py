"""Эксперимент с текстом: варианты словарей и нарезка описаний для модели на том же батче, сверка с полями hh

Правильных ответов в датасете нет, но у hh есть поля «опыт» и «график». Они не равны грейду
и формату, поэтому сравниваем грубо: попал ли грейд в разумный для опыта диапазон
и нашли ли мы удалёнку у вакансий с графиком «Удаленная работа»
"""
import json
import time
from collections import Counter

import httpx

from stream import model
from stream.config import BATCH_FILE, MODEL, RESULTS, setup_logging
from stream.regex_model import VARIANTS, decide

log = setup_logging("experiment")

EXPECTED_GRADES = {
    "Нет опыта": {"junior"},
    "От 1 года до 3 лет": {"junior", "middle"},
    "От 3 до 6 лет": {"middle", "senior", "lead"},
    "Более 6 лет": {"senior", "lead"},
}
REMOTE_SCHEDULE = "Удаленная работа"


def main() -> None:
    batch = [json.loads(line) for line in BATCH_FILE.open(encoding="utf-8")]
    log.info("batch %d, experience: %s", len(batch), dict(Counter(r["experience"] for r in batch)))
    log.info("schedule: %s", dict(Counter(r["schedule"] for r in batch)))
    remote_ref = [r for r in batch if r["schedule"] == REMOTE_SCHEDULE]

    summary = {}
    for variant in VARIANTS:
        answers = [decide(r["name"], r["description"], variant) for r in batch]
        known = [(r, a) for r, a in zip(batch, answers) if a["grade"] != "unknown"]
        fits = sum(a["grade"] in EXPECTED_GRADES.get(r["experience"], set()) for r, a in known)
        found_format = [a for a in answers if a["work_format"] != "не указано"]
        remote_hit = sum(
            a["work_format"] in ("удалённо", "гибрид")
            for r, a in zip(batch, answers) if r["schedule"] == REMOTE_SCHEDULE
        )
        said_remote = [(r, a) for r, a in zip(batch, answers) if a["work_format"] == "удалённо"]
        remote_ok = sum(r["schedule"] == REMOTE_SCHEDULE for r, _ in said_remote)
        summary[variant] = {
            "grade_known": len(known),
            "grade_fits_experience": fits,
            "format_known": len(found_format),
            "remote_reference": len(remote_ref),
            "remote_found": remote_hit,
            "said_remote": len(said_remote),
            "said_remote_and_schedule_remote": remote_ok,
            "grades": dict(Counter(a["grade"] for a in answers)),
            "formats": dict(Counter(a["work_format"] for a in answers)),
        }
        s = summary[variant]
        log.info(
            "%s: grade known %d/%d, fits experience %d/%d; format known %d/%d; "
            "remote by schedule %d, found %d; said remote %d, of them schedule remote %d",
            variant, s["grade_known"], len(batch), fits, s["grade_known"], s["format_known"], len(batch),
            len(remote_ref), remote_hit, len(said_remote), remote_ok,
        )
        log.info("%s grades %s, formats %s", variant, s["grades"], s["formats"])

    out = RESULTS / "experiment_variants.json"
    out.write_text(json.dumps(summary, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    log.info("written %s", out)

    if MODEL != "regex":
        chunk_experiment(batch)


def score(batch: list[dict], answers: list[dict]) -> dict:
    fits = sum(a["grade"] in EXPECTED_GRADES.get(r["experience"], set()) for r, a in zip(batch, answers))
    remote = [(r, a) for r, a in zip(batch, answers) if r["schedule"] == REMOTE_SCHEDULE]
    said_remote = [(r, a) for r, a in zip(batch, answers) if a["work_format"] == "удалённо"]
    return {
        "n": len(batch),
        "grade_fits_experience": fits,
        "format_known": sum(a["work_format"] != "не указано" for a in answers),
        "remote_reference": len(remote),
        "remote_found": sum(a["work_format"] in ("удалённо", "гибрид") for _, a in remote),
        "said_remote": len(said_remote),
        "said_remote_and_schedule_remote": sum(r["schedule"] == REMOTE_SCHEDULE for r, _ in said_remote),
        "grades": dict(Counter(a["grade"] for a in answers)),
        "formats": dict(Counter(a["work_format"] for a in answers)),
    }


def chunk_experiment(batch: list[dict]) -> None:
    """Этап 2 карточки: всё описание одним куском против нарезки на куски, на тех же вакансиях"""
    client = httpx.Client()
    long = [r for r in batch if len(r["description"]) > model.CHUNK_CHARS]
    log.info("model %s, chunk %d chars, long descriptions %d of %d", MODEL, model.CHUNK_CHARS, len(long), len(batch))
    summary = {}
    for mode, size in (("whole", None), ("chunks", model.CHUNK_CHARS)):
        started = time.monotonic()
        answers = [model.decide(client, r["name"], r["description"], size) for r in long]
        took = time.monotonic() - started
        s = score(long, answers) | {"seconds": round(took, 1), "chunks_total": sum(a["chunks"] for a in answers)}
        summary[mode] = s
        log.info(
            "%s: %.1f s for %d, chunks %d; grade fits experience %d/%d; format known %d/%d; "
            "remote by schedule %d, found %d; said remote %d, of them schedule remote %d",
            mode, took, len(long), s["chunks_total"], s["grade_fits_experience"], len(long), s["format_known"],
            len(long), s["remote_reference"], s["remote_found"], s["said_remote"], s["said_remote_and_schedule_remote"],
        )
        log.info("%s grades %s, formats %s", mode, s["grades"], s["formats"])
        summary[mode + "_answers"] = {str(r["vacancy_id"]): [a["grade"], a["work_format"]] for r, a in zip(long, answers)}
    changed = [v for v in summary["whole_answers"] if summary["whole_answers"][v] != summary["chunks_answers"][v]]
    log.info("answers changed by chunking: %d of %d", len(changed), len(long))
    # третий вариант без новых запросов: грейд из целого описания, формат из кусков
    mixed = [
        {"grade": summary["whole_answers"][str(r["vacancy_id"])][0],
         "work_format": summary["chunks_answers"][str(r["vacancy_id"])][1]}
        for r in long
    ]
    s = score(long, mixed)
    summary["mixed"] = s
    log.info(
        "mixed (grade whole, format chunks): grade fits experience %d/%d; format known %d/%d; "
        "remote by schedule %d, found %d; said remote %d, of them schedule remote %d",
        s["grade_fits_experience"], len(long), s["format_known"], len(long), s["remote_reference"],
        s["remote_found"], s["said_remote"], s["said_remote_and_schedule_remote"],
    )
    out = RESULTS / "experiment_chunks.json"
    out.write_text(json.dumps(summary, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    log.info("written %s", out)


if __name__ == "__main__":
    main()
