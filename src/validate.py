from __future__ import annotations

import re

import pandas as pd

from common import ANSWER_COLUMNS, ANSWERS_TABLE, RESULTS, catalog, fmt_int

GRADES = {"junior", "middle", "senior", "lead", "unknown"}
FORMATS = {"офис", "гибрид", "удалённо", "не указано"}


def main() -> int:
    batch = pd.read_csv(RESULTS / "batch.csv")
    answers = pd.read_csv(RESULTS / "answers.csv")

    sent = set(batch["vacancy_id"].astype(int))
    got = list(answers["vacancy_id"].astype(int))
    got_set = set(got)
    table = catalog().load_table(ANSWERS_TABLE)
    stored = table.scan().to_arrow().to_pandas()
    table_rows = len(stored)
    matching_rows = stored.sort_values("vacancy_id").reset_index(drop=True).astype("string").equals(
        answers.sort_values("vacancy_id").reset_index(drop=True).astype("string")
    )
    timestamps = answers["answered_at"].fillna("")
    invalid_dates = sum(
        not re.fullmatch(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:Z|[+-]\d{2}:\d{2})", value)
        or pd.isna(pd.to_datetime(value, errors="coerce"))
        for value in timestamps
    )

    checks = [
        ("отправлено", fmt_int(len(batch))),
        ("ответов в файле", fmt_int(len(answers))),
        ("уникальных vacancy_id", fmt_int(len(got_set))),
        ("дублей vacancy_id", fmt_int(len(got) - len(got_set))),
        ("потеряно", fmt_int(len(sent - got_set))),
        ("лишних", fmt_int(len(got_set - sent))),
        ("строк в Iceberg", fmt_int(table_rows)),
        ("строки Iceberg и CSV совпадают", "да" if matching_rows else "нет"),
        ("файлов Parquet в Iceberg", fmt_int(len(table.inspect.files()))),
        ("колонок в файле", fmt_int(len(answers.columns))),
        ("колонки совпадают", "да" if tuple(answers.columns) == ANSWER_COLUMNS else "нет"),
        ("пустых grade", fmt_int(int(answers["grade"].isna().sum()))),
        ("пустых work_format", fmt_int(int(answers["work_format"].isna().sum()))),
        ("grade вне списка", fmt_int(int((~answers["grade"].isin(GRADES)).sum()))),
        ("формат вне списка", fmt_int(int((~answers["work_format"].isin(FORMATS)).sum()))),
        ("некорректных answered_at", fmt_int(invalid_dates)),
    ]
    pd.DataFrame(checks, columns=["проверка", "значение"]).to_csv(
        RESULTS / "validation.csv", index=False, encoding="utf-8"
    )
    print(pd.DataFrame(checks, columns=["проверка", "значение"]).to_string(index=False))

    bad = any(
        [
            len(answers) != len(batch),
            len(got_set) != len(got),
            len(sent - got_set),
            len(got_set - sent),
            not matching_rows,
            invalid_dates,
            tuple(answers.columns) != ANSWER_COLUMNS,
            answers["grade"].isna().any(),
            answers["work_format"].isna().any(),
            (~answers["grade"].isin(GRADES)).any(),
            (~answers["work_format"].isin(FORMATS)).any(),
        ]
    )
    print("\nИТОГ:", "есть ошибки" if bad else "ошибок нет")

    return 1 if bad else 0


if __name__ == "__main__":
    main()
