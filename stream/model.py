"""Decision model в Ollama через /v1/systemone: модель не пишет текст, а выбирает из заданных вариантов

Описание режется на куски, по каждому задаются оба вопроса, ответы объединяются (совет из этапа 3 карточки, сервис 2)
"""
import os

import httpx

from stream.config import MODEL, OLLAMA_URL
from stream.schemas import FORMATS, GRADES

CHUNK_CHARS = int(os.environ.get("CHUNK_CHARS", "1000"))
CHUNK_OVERLAP = 150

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
            "гибрид": "гибрид: часть дней в офисе, часть удалённо, или офис и удалёнка на выбор",
            "удалённо": "полностью удалённая работа",
            "не указано": "формат работы в этом тексте не указан",
        },
    },
}
if set(QUESTIONS["grade"]["criteria"]) != set(GRADES) or set(QUESTIONS["work_format"]["criteria"]) != set(FORMATS):
    raise RuntimeError("варианты ответа модели разошлись со схемой топика answers")


def chunks(text: str, size: int = CHUNK_CHARS) -> list[str]:
    if len(text) <= size:
        return [text]
    parts, start = [], 0
    while start < len(text):
        parts.append(text[start:start + size])
        if start + size >= len(text):
            break
        start += size - CHUNK_OVERLAP
    return parts


def ask(client: httpx.Client, name: str, text: str) -> dict[str, dict]:
    response = client.post(
        f"{OLLAMA_URL}/v1/systemone",
        json={"model": MODEL, "state": {"вакансия": name, "текст": text}, "questions": QUESTIONS,
              "keep_alive": "30m"},
        timeout=120,
    )
    response.raise_for_status()
    answers = response.json()["answers"]
    return {name: answers[name] for name in QUESTIONS}


def combine(parts: list[dict[str, dict]]) -> dict:
    # грейд: вероятности кусков, взвешенные уверенностью, - кусок про условия работы о грейде не знает
    weights = [max(p["grade"]["confidence"], 1e-3) for p in parts]
    grade_probs = {
        g: sum(w * p["grade"]["probabilities"][g] for w, p in zip(weights, parts)) / sum(weights) for g in GRADES
    }
    grade = max(grade_probs, key=grade_probs.get)
    # формат: если хоть один кусок сказал гибрид или удалённо - так и есть, формат часто в самом конце
    picked = [p["work_format"]["choice"] for p in parts]
    by_format = {f: max(p["work_format"]["probabilities"][f] for p in parts) for f in FORMATS}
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


def decide(client: httpx.Client, name: str, description: str, chunk_chars: int | None = CHUNK_CHARS) -> dict:
    """chunk_chars=None - всё описание одним запросом, для сравнения «до и после» нарезки"""
    pieces = [description] if chunk_chars is None else chunks(description, chunk_chars)
    return combine([ask(client, name, piece) for piece in pieces])


def decide_mixed(client: httpx.Client, name: str, description: str) -> dict:
    """Грейд по всему описанию, формат по кускам - так лучше всего в эксперименте с нарезкой

    Нарезка помогает формату, который часто стоит в конце, а грейду мешает: кусок без требований
    к опыту тянет ответ к junior
    """
    whole = decide(client, name, description, None)
    parts = decide(client, name, description)
    return whole | {
        "work_format": parts["work_format"],
        "format_confidence": parts["format_confidence"],
        "chunks": parts["chunks"],
    }
