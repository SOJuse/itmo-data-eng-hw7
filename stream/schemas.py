"""Схемы сообщений двух топиков (JSON Schema) и проверка сообщения перед отправкой"""

GRADES = ("junior", "middle", "senior", "lead")
FORMATS = ("офис", "гибрид", "удалённо", "не указано")

VACANCY_SCHEMA = {
    "$schema": "https://json-schema.org/draft/2020-12/schema",
    "title": "vacancies",
    "type": "object",
    "required": ["vacancy_id", "name", "description", "sent_at"],
    "additionalProperties": False,
    "properties": {
        "vacancy_id": {"type": "integer"},
        "name": {"type": "string"},
        "description": {"type": "string"},
        "sent_at": {"type": "string", "format": "date-time"},
    },
}

ANSWER_SCHEMA = {
    "$schema": "https://json-schema.org/draft/2020-12/schema",
    "title": "answers",
    "type": "object",
    "required": ["vacancy_id", "grade", "work_format", "model", "answered_at"],
    "additionalProperties": False,
    "properties": {
        "vacancy_id": {"type": "integer"},
        # unknown - в тексте нет ни одного слова о грейде (вариант на ключевых словах из карточки)
        "grade": {"enum": [*GRADES, "unknown"]},
        "work_format": {"enum": list(FORMATS)},
        "model": {"type": "string"},
        "answered_at": {"type": "string", "format": "date-time"},
        # свои поля: у модели - уверенность и число кусков описания, у регулярок - найденные слова
        "grade_confidence": {"type": "number"},
        "format_confidence": {"type": "number"},
        "chunks": {"type": "integer"},
        "grade_evidence": {"type": "string"},
        "format_evidence": {"type": "string"},
    },
}

_TYPES = {"integer": int, "string": str, "number": (int, float)}


def validate(message: dict, schema: dict) -> dict:
    """Своя короткая проверка вместо библиотеки: схемы плоские, хватает типов, enum и состава полей"""
    missing = [k for k in schema["required"] if k not in message]
    extra = [k for k in message if k not in schema["properties"]]
    if missing or extra:
        raise ValueError(f"{schema['title']}: нет полей {missing}, лишние {extra}")
    for key, value in message.items():
        rule = schema["properties"][key]
        if "enum" in rule and value not in rule["enum"]:
            raise ValueError(f"{schema['title']}.{key}: {value!r} не из {rule['enum']}")
        if "type" in rule and (isinstance(value, bool) or not isinstance(value, _TYPES[rule["type"]])):
            raise ValueError(f"{schema['title']}.{key}: ожидали {rule['type']}, пришло {type(value).__name__}")
    return message
