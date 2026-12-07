"""Эксперимент с текстом: три варианта словарей на том же батче, сверка с полями hh

Правильных ответов в датасете нет, но у hh есть поля «опыт» и «график». Они не равны грейду
и формату, поэтому сравниваем грубо: попал ли грейд в разумный для опыта диапазон
и нашли ли мы удалёнку у вакансий с графиком «Удаленная работа»
"""
import json
from collections import Counter

from stream.config import BATCH_FILE, RESULTS, setup_logging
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


if __name__ == "__main__":
    main()
