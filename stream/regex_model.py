"""Запасная модель на регулярках: грейд и формат по ключевым словам, с основами слов вместо лемматизации"""
import re

# основы слов ловят падежи и рода: «младшего», «старшая», «удалённой», «гибридный»
GRADE_PATTERNS = {
    "lead": r"\b(?:team\s*lead|tech\s*lead|teamlead|techlead|lead|лид\w*|тимлид\w*|техлид\w*|руководител\w*)\b",
    "senior": r"\b(?:senior|sr\.?|сеньор\w*|синьор\w*|старш\w*|ведущ\w*)\b",
    "middle": r"\b(?:middle|mid|мидл\w*|миддл\w*)\b",
    "junior": r"\b(?:junior|jr\.?|intern|trainee|джун\w*|младш\w*|стаж[её]р\w*|начинающ\w*)\b",
}
FORMAT_PATTERNS = {
    "гибрид": r"\b(?:гибрид\w*|hybrid|частично\s+удал[её]нн\w*|смешанн\w*\s+формат\w*)\b",
    "удалённо": r"\b(?:удал[её]нн\w*|удал[её]нк\w*|remote|дистанц\w*|из\s+дома)\b",
    "офис": r"\b(?:офис\w*|office|on-?site)\b",
}
COMPILED_GRADES = {k: re.compile(v) for k, v in GRADE_PATTERNS.items()}
COMPILED_FORMATS = {k: re.compile(v) for k, v in FORMAT_PATTERNS.items()}


def _grade(text: str) -> str | None:
    hits = {g: len(p.findall(text)) for g, p in COMPILED_GRADES.items()}
    hits = {g: n for g, n in hits.items() if n}
    if not hits:
        return None
    # при равенстве - старший грейд: «junior/middle» в описании чаще про рост, чем про найм
    return max(hits, key=lambda g: (hits[g], list(GRADE_PATTERNS).index(g) * -1))


def decide(name: str, description: str) -> dict:
    title, body = name.lower(), description.lower()
    # грейд в названии надёжнее: в описании часто пишут, кем можно вырасти
    grade = _grade(title) or _grade(body) or "unknown"
    text = f"{title}\n{body}"
    found = [f for f, p in COMPILED_FORMATS.items() if p.search(text)]
    if "гибрид" in found or {"удалённо", "офис"} <= set(found):
        work_format = "гибрид"
    elif found:
        work_format = found[0]
    else:
        work_format = "не указано"
    return {"grade": grade, "work_format": work_format, "grade_confidence": None,
            "format_confidence": None, "chunks": 1}
