"""Decision model в Ollama через /v1/systemone: модель не пишет текст, а выбирает из заданных вариантов"""
import os

import httpx

from stream.config import MODEL, OLLAMA_URL
from stream.schemas import FORMATS, GRADES

CHUNK_CHARS = int(os.environ.get("CHUNK_CHARS", "1500"))
CHUNK_OVERLAP = 200
# без нарезки длинное описание всё равно обрезаем: у d3 контекст 4096 токенов
WHOLE_LIMIT_CHARS = 6000

QUESTIONS = {
    "grade": {
        "type": "choice",
        "instructions": "Какой грейд у специалиста, которого ищут в этой вакансии?",
        "criteria": {
            "junior": "junior, младший или начинающий разработчик, стажёр, опыт до года",
            "middle": "middle, разработчик среднего уровня, опыт 1-3 года",
            "senior": "senior, старший или ведущий разработчик, опыт от 3-5 лет",
            "lead": "lead, тимлид или техлид, руководит командой",
        },
    },
    "work_format": {
        "type": "choice",
        "instructions": "Какой формат работы указан в вакансии?",
        "criteria": {
            "офис": "работа в офисе",
            "гибрид": "гибрид: часть дней в офисе, часть удалённо",
            "удалённо": "полностью удалённая работа",
            "не указано": "формат работы в этом тексте не указан",
        },
    },
}
if set(QUESTIONS["grade"]["criteria"]) != set(GRADES) or set(QUESTIONS["work_format"]["criteria"]) != set(FORMATS):
    raise RuntimeError("варианты ответа модели разошлись со схемой топика answers")


def chunks(text: str) -> list[str]:
    if len(text) <= CHUNK_CHARS:
        return [text]
    parts, start = [], 0
    while start < len(text):
        parts.append(text[start:start + CHUNK_CHARS])
        start += CHUNK_CHARS - CHUNK_OVERLAP
    return parts


def ask(client: httpx.Client, state: str) -> dict[str, dict]:
    response = client.post(
        f"{OLLAMA_URL}/v1/systemone",
        json={"model": MODEL, "state": state, "questions": QUESTIONS},
        timeout=120,
    )
    response.raise_for_status()
    body = response.json()
    answers = body.get("answers", body)
    return {name: answers[name] for name in QUESTIONS}


def combine(parts: list[dict[str, dict]]) -> dict:
    # грейд: средние вероятности по кускам, итог - вариант с наибольшей
    grade_probs = {g: sum(p["grade"]["probabilities"][g] for p in parts) / len(parts) for g in GRADES}
    grade = max(grade_probs, key=grade_probs.get)
    # формат: если хоть один кусок сказал гибрид или удалённо - так и есть, формат часто в самом конце
    by_format = {f: max(p["work_format"]["probabilities"][f] for p in parts) for f in FORMATS}
    picked = [p["work_format"]["choice"] for p in parts]
    if "гибрид" in picked or "удалённо" in picked:
        work_format = max(("гибрид", "удалённо"), key=lambda f: (f in picked, by_format[f]))
    elif "офис" in picked:
        work_format = "офис"
    else:
        work_format = "не указано"
    return {
        "grade": grade,
        "work_format": work_format,
        "grade_confidence": round(grade_probs[grade], 4),
        "format_confidence": round(by_format[work_format], 4),
        "chunks": len(parts),
    }


def decide(client: httpx.Client, name: str, description: str, chunked: bool = True) -> dict:
    pieces = chunks(description) if chunked else [description[:WHOLE_LIMIT_CHARS]]
    parts = [ask(client, f"Вакансия: {name}\n\n{piece}") for piece in pieces]
    return combine(parts)
