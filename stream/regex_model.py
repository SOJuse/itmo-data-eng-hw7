"""Модель на ключевых словах: грейд и формат работы из названия и описания вакансии

Лемматизатора нет: падежи и рода ловим основами слов («младш» - младший, младшего, младшая),
синонимы и англицизмы перечислены явно. Варианты нужны для эксперимента с текстом (stream.experiment)
"""
import re

GRADE_ORDER = ("lead", "senior", "middle", "junior")

# точные слова из карточки, без морфологии и синонимов - отправная точка эксперимента
EXACT_GRADES = {g: rf"\b{g}\b" for g in GRADE_ORDER}
EXACT_FORMATS = {"гибрид": r"\bгибрид\b", "удалённо": r"\bудал[её]нно\b", "офис": r"\bофис\b"}

STEM_GRADES = {
    "lead": r"\b(?:team\s?lead|tech\s?lead|lead|тим\s?лид\w*|тех\s?лид\w*|лид\b|руководител\w*\s+(?:группы|команды|направления))",
    "senior": r"\b(?:senior|sr\b|сеньор\w*|синьор\w*|старш\w*|ведущ\w*)",
    "middle": r"\b(?:middle|mid\b|мидл\w*|миддл\w*)",
    "junior": r"\b(?:junior|jr\b|intern\b|trainee|джун\w*|младш\w*|стаж[её]р\w*|начинающ\w*)",
}
STEM_FORMATS = {
    "гибрид": r"\b(?:гибрид\w*|hybrid|частично\s+удал[её]н\w*|совмещ\w*\s+офис\w*)",
    "удалённо": r"\b(?:удал[её]н\w*|remote|дистанц\w*|из\s+дома|в\s+любой\s+точке)",
    "офис": r"\b(?:офис\w*|office|on-?site)",
}

VARIANTS = {
    # имя варианта: (словари, грейд сначала в названии)
    "exact": (EXACT_GRADES, EXACT_FORMATS, False),
    "stems": (STEM_GRADES, STEM_FORMATS, False),
    "stems_title_first": (STEM_GRADES, STEM_FORMATS, True),
}
DEFAULT_VARIANT = "stems_title_first"


def _compile(patterns: dict[str, str]) -> dict[str, re.Pattern]:
    return {k: re.compile(v) for k, v in patterns.items()}


COMPILED = {name: (_compile(g), _compile(f), title_first) for name, (g, f, title_first) in VARIANTS.items()}


def _grade(text: str, patterns: dict[str, re.Pattern]) -> tuple[str, str] | None:
    hits = {g: p.findall(text) for g, p in patterns.items()}
    hits = {g: words for g, words in hits.items() if words}
    if not hits:
        return None
    # чаще упомянутый грейд, при равенстве - старший: «junior и middle» в описании обычно про рост
    best = max(hits, key=lambda g: (len(hits[g]), -GRADE_ORDER.index(g)))
    return best, hits[best][0]


def decide(name: str, description: str, variant: str = DEFAULT_VARIANT) -> dict:
    grades, formats, title_first = COMPILED[variant]
    title, body = name.lower(), description.lower()

    if title_first and (found := _grade(title, grades)):
        grade, grade_evidence = found[0], f"название: {found[1]}"
    elif found := _grade(f"{title}\n{body}", grades):
        grade, grade_evidence = found[0], f"текст: {found[1]}"
    else:
        grade, grade_evidence = "unknown", ""

    text = f"{title}\n{body}"
    matches = {f: m.group(0) for f, p in formats.items() if (m := p.search(text))}
    # «офис или удалёнка на выбор» - тоже гибрид для нашей задачи: сотрудник бывает и там, и там
    if "гибрид" in matches:
        work_format = "гибрид"
    elif "удалённо" in matches and "офис" in matches:
        work_format = "гибрид"
    elif matches:
        work_format = next(iter(matches))
    else:
        work_format = "не указано"
    format_evidence = ", ".join(matches.values())
    return {"grade": grade, "work_format": work_format,
            "grade_evidence": grade_evidence, "format_evidence": format_evidence}
