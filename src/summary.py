from __future__ import annotations

import pandas as pd

from common import OUTPUTS, RESULTS, fmt_int


def main() -> int:
    progress = pd.read_csv(OUTPUTS / "decision_progress.csv")
    lag = pd.read_csv(RESULTS / "lag.csv")
    sink = pd.read_csv(OUTPUTS / "sink_progress.csv")

    if progress.empty or lag.empty or sink.empty:
        raise RuntimeError("В журналах нет данных завершённого прогона")

    total = len(progress)
    runs = progress.groupby("run").agg(start=("started_s", "min"), end=("elapsed_s", "max"))
    active = (runs["end"] - runs["start"]).sum()
    if active <= 0:
        raise RuntimeError("Активное время прогона должно быть положительным")
    speed = total / active * 60

    rows = [
        ("обработано вакансий", fmt_int(total)),
        ("активное время обработки, с", f"{active:.1f}"),
        ("скорость, вакансий в минуту", f"{speed:.1f}"),
        ("максимальный наблюдавшийся лаг", fmt_int(lag["lag"].max())),
        ("средний лаг", f"{lag['lag'].mean():.1f}"),
        ("последний лаг", fmt_int(lag["lag"].iloc[-1])),
        ("записано в Iceberg", fmt_int(sink["total"].iloc[-1])),
    ]
    out = RESULTS / "metrics.csv"
    pd.DataFrame(rows, columns=["показатель", "значение"]).to_csv(
        out, index=False, encoding="utf-8"
    )
    print(pd.DataFrame(rows, columns=["показатель", "значение"]).to_string(index=False))
    print(f"\nфайл: {out}")

    return 0


if __name__ == "__main__":
    main()
