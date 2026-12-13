from __future__ import annotations

import argparse

import pandas as pd

from common import RESULTS, catalog, fmt_int


def load_silver() -> pd.DataFrame:
    table = catalog().load_table("silver.vacancies")
    arrow = table.scan(selected_fields=("vacancy_id", "name", "published_at")).to_arrow()

    return arrow.to_pandas()


def load_descriptions() -> pd.DataFrame:
    table = catalog().load_table("bronze.vacancies")
    arrow = table.scan(selected_fields=("vacancy_id", "description")).to_arrow()

    return arrow.to_pandas()


def build_batch(limit: int) -> tuple[pd.DataFrame, list[tuple[str, str]]]:
    silver = load_silver()
    bronze = load_descriptions()

    silver["vacancy_id"] = pd.to_numeric(silver["vacancy_id"], errors="coerce")
    silver = silver.dropna(subset=["vacancy_id"]).copy()
    silver["vacancy_id"] = silver["vacancy_id"].astype("int64")

    bronze["vacancy_id"] = pd.to_numeric(bronze["vacancy_id"], errors="coerce")
    bronze = bronze.dropna(subset=["vacancy_id"]).drop_duplicates("vacancy_id")
    bronze["vacancy_id"] = bronze["vacancy_id"].astype("int64")

    df = silver.merge(bronze, on="vacancy_id", how="left")
    df["description"] = df["description"].fillna("").astype(str)
    df["published_at"] = pd.to_datetime(df["published_at"], errors="coerce")
    df = df.dropna(subset=["published_at"])

    df = df.sort_values(["published_at", "vacancy_id"], ascending=[False, False])
    before = len(df)
    df = df.drop_duplicates(subset=["description"], keep="first")

    selected = df.head(limit).copy()
    selected["published_at"] = selected["published_at"].dt.strftime("%Y-%m-%d")

    stats = [
        ("строк в silver", fmt_int(len(silver))),
        ("уникальных описаний", fmt_int(len(df))),
        ("удалено повторов описания", fmt_int(before - len(df))),
        ("в выборке", fmt_int(len(selected))),
        ("без описания", fmt_int(int((selected["description"] == "").sum()))),
    ]

    return selected, stats


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--limit", type=int, default=200)
    args = parser.parse_args()

    RESULTS.mkdir(parents=True, exist_ok=True)
    batch, stats = build_batch(args.limit)
    out = RESULTS / "batch.csv"
    batch[["vacancy_id", "name", "description", "published_at"]].to_csv(
        out, index=False, encoding="utf-8"
    )

    pd.DataFrame(stats, columns=["показатель", "значение"]).to_csv(
        RESULTS / "batch_stats.csv", index=False, encoding="utf-8"
    )
    print(pd.DataFrame(stats, columns=["показатель", "значение"]).to_string(index=False))
    print(f"\nфайл: {out}")
    print("первые vacancy_id:", ", ".join(str(v) for v in batch["vacancy_id"].head(10)))

    return 0


if __name__ == "__main__":
    main()
