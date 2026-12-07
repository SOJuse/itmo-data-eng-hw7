"""Модель на ключевых словах: грейд и формат работы из названия и описания вакансии

Лемматизатора нет: падежи и рода ловим основами слов («младш» - младший, младшего, младшая),
синонимы и англицизмы перечислены явно. Варианты - шаги эксперимента с текстом (stream.experiment)
"""
import re

GRADE_ORDER = ("lead", "senior", "middle", "junior")
ROLE = r"(?:\s+\w+)?\s+(?:разработчик\w*|программист\w*|инженер\w*|frontend\w*|фронтенд\w*)"

# точные слова из карточки, без морфологии и синонимов - отправная точка эксперимента
EXACT_GRADES = {g: rf"\b{g}\b" for g in GRADE_ORDER}
EXACT_FORMATS = {"гибрид": r"\bгибрид\b", "удалённо": r"\bудал[её]нно\b", "офис": r"\bофис\b"}

STEM_GRADES = {
    "lead": r"\b(?:team\s?lead|tech\s?lead|lead|тим\s?лид\w*|тех\s?лид\w*|лид\b|руководител\w*\s+(?:группы|команды|направления))",
    "senior": r"\b(?:senior|sr\b|сеньор\w*|синьор\w*|старш\w*|ведущ\w*)",
    "middle": r"\b(?:middle|mid\b|мидл\w*|миддл\w*)",
    "junior": r"\b(?:junior|jr\b|intern\b|trainee|джун\w*|младш\w*|стаж[её]р\w*|начинающ\w*)",
}
# в описании «ведущих компаний», «работа с тимлидом» - не про того, кого ищут:
# русские слова считаем только рядом с должностью, а лида - только по названию вакансии
STRICT_BODY_GRADES = {
    "senior": rf"\b(?:senior|сеньор\w*|синьор\w*|(?:старш|ведущ)\w*{ROLE})",
    "middle": r"\b(?:middle|мидл\w*|миддл\w*)",
    "junior": rf"\b(?:junior|intern\b|trainee|джун\w*|стаж[её]р\w*|(?:младш|начинающ)\w*{ROLE})",
}
STEM_FORMATS = {
    "гибрид": r"\b(?:гибрид\w*|hybrid|частично\s+удал[её]н\w*|совмещ\w*\s+офис\w*|из\s+дома\s+несколько\s+дней)",
    "удалённо": r"\b(?:удал[её]н\w*|remote|дистанц\w*|из\s+дома|в\s+любой\s+точке)",
    "офис": r"\b(?:офис\w*|office|on-?site)",
}
# «работа в офисе, не удалённый формат», «удалённый формат не рассматриваем» - слово есть, удалёнки нет
NEGATED_REMOTE = re.compile(
    r"\bне\s+(?:\w+\s+)?(?:удал[её]н\w*|remote)"
    r"|(?:удал[её]н\w*|remote)(?:\s+\w+){0,2}\s+не\s+(?:рассматрива\w*|предусм\w*|возмож\w*)"
)

VARIANTS = {
    "exact": dict(title=EXACT_GRADES, body=EXACT_GRADES, formats=EXACT_FORMATS, title_first=False, negation=False),
    "stems": dict(title=STEM_GRADES, body=STEM_GRADES, formats=STEM_FORMATS, title_first=False, negation=False),
    "stems_title_first": dict(title=STEM_GRADES, body=STEM_GRADES, formats=STEM_FORMATS,
                              title_first=True, negation=False),
    "stems_title_first_negation": dict(title=STEM_GRADES, body=STEM_GRADES, formats=STEM_FORMATS,
                                       title_first=True, negation=True),
    "final": dict(title=STEM_GRADES, body=STRICT_BODY_GRADES, formats=STEM_FORMATS, title_first=True, negation=True),
}
DEFAULT_VARIANT = "final"


def _compile(patterns: dict[str, str]) -> dict[str, re.Pattern]:
    return {k: re.compile(v) for k, v in patterns.items()}


COMPILED = {
    name: {**v, "title": _compile(v["title"]), "body": _compile(v["body"]), "formats": _compile(v["formats"])}
    for name, v in VARIANTS.items()
}


def _grade(text: str, patterns: dict[str, re.Pattern]) -> tuple[str, str] | None:
    hits = {g: [m.group(0) for m in p.finditer(text)] for g, p in patterns.items()}
    hits = {g: words for g, words in hits.items() if words}
    if not hits:
        return None
    # чаще упомянутый грейд, при равенстве - старший: «Middle/Senior» в названии - вилка, берём верх
    best = max(hits, key=lambda g: (len(hits[g]), -GRADE_ORDER.index(g)))
    return best, hits[best][0]


def decide(name: str, description: str, variant: str = DEFAULT_VARIANT) -> dict:
    v = COMPILED[variant]
    title, body = name.lower(), description.lower()

    if v["title_first"] and (found := _grade(title, v["title"])):
        grade, grade_evidence = found[0], f"название: {found[1]}"
    elif found := _grade(f"{title}\n{body}", v["body"]):
        grade, grade_evidence = found[0], f"текст: {found[1]}"
    else:
        grade, grade_evidence = "unknown", ""

    text = f"{title}\n{body}"
    if v["negation"]:
        text = NEGATED_REMOTE.sub(" ", text)
    matches = {f: m.group(0) for f, p in v["formats"].items() if (m := p.search(text))}
    # «офис или удалёнка на выбор» - для нас тоже гибрид: сотрудник бывает и там, и там
    if "гибрид" in matches or {"удалённо", "офис"} <= set(matches):
        work_format = "гибрид"
    elif matches:
        work_format = next(iter(matches))
    else:
        work_format = "не указано"
    return {"grade": grade, "work_format": work_format,
            "grade_evidence": grade_evidence, "format_evidence": ", ".join(matches.values())}
