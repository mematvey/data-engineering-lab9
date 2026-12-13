from __future__ import annotations

import re

GRADE_RULES = (
    ("lead", r"lead|лид|ведущ\w*|руководитель\w*|(?:team|tech)[ -]?lead|тимлид\w*"),
    ("senior", r"senior|сеньор\w*|синьор\w*|сениор\w*|старш\w*"),
    ("middle", r"middle|мидл\w*|миддл\w*"),
    ("junior", r"junior|джун\w*|стажер\w*|интерн\w*|intern(?:ship)?|младш\w*"),
)

FORMAT_RULES = (
    ("гибрид", r"гибрид\w*|hybrid|частично удаленн\w*|partially remote"),
    ("удалённо", r"удаленно|удаленн\w* (?:работ\w*|формат\w*)|remote|дистанционно|дистанционн\w*\)? (?:работ\w*|формат\w*)|на дому|из дома|home ?office"),
    ("офис", r"офис\w*|office|на месте работодателя"),
)

NEGATED_REMOTE = (
    r"\b(?:не удаленно|без (?:возможности )?удаленн\w* (?:работ\w*|формат\w*)"
    r"|удаленн\w* (?:работ\w*|формат\w*) не (?:предусмотрен\w*|возмож\w*)|no remote)\b"
)


def normalize(text: str) -> str:
    text = text.lower().replace("ё", "е")

    return re.sub(r"\s+", " ", text)


def match(rules: tuple[tuple[str, str], ...], text: str, default: str) -> str:
    return next(
        (label for label, pattern in rules if re.search(rf"\b(?:{pattern})\b", text)),
        default,
    )


def classify(name: str, description: str) -> dict[str, str]:
    title = normalize(name)
    body = normalize(description)
    grade = match(GRADE_RULES, title, "unknown")
    if grade == "unknown":
        grade = match(GRADE_RULES, body, "unknown")

    text = re.sub(NEGATED_REMOTE, " ", f"{title} {body}")
    work_format = match(FORMAT_RULES, text, "не указано")

    return {"grade": grade, "work_format": work_format}
