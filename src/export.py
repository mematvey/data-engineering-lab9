from __future__ import annotations

import pandas as pd

from common import ANSWER_COLUMNS, ANSWERS_TABLE, RESULTS, catalog, fmt_int


def main() -> int:
    table = catalog().load_table(ANSWERS_TABLE)
    df = table.scan().to_arrow().to_pandas()
    df = df[list(ANSWER_COLUMNS)].sort_values("vacancy_id").reset_index(drop=True)
    out = RESULTS / "answers.csv"
    df.to_csv(out, index=False, encoding="utf-8")

    summary = [
        ("строк", fmt_int(len(df))),
        *[(f"grade {key}", fmt_int(value)) for key, value in df["grade"].value_counts().items()],
        *[
            (f"формат {key}", fmt_int(value))
            for key, value in df["work_format"].value_counts().items()
        ],
    ]
    pd.DataFrame(summary, columns=["показатель", "значение"]).to_csv(
        RESULTS / "answers_summary.csv", index=False, encoding="utf-8"
    )
    print(pd.DataFrame(summary, columns=["показатель", "значение"]).to_string(index=False))
    print(f"\nфайл: {out}")

    return 0


if __name__ == "__main__":
    main()
