from __future__ import annotations

import argparse
import csv
import subprocess
import time
from pathlib import Path

from common import GROUP_DECISION, KAFKA, KAFKA_CONTAINER, RESULTS, TOPIC_VACANCIES


def read_group(group: str, topic: str) -> tuple[int, int, int] | None:
    command = [
        "docker",
        "exec",
        KAFKA_CONTAINER,
        "kafka-consumer-groups",
        "--bootstrap-server",
        KAFKA,
        "--describe",
        "--group",
        group,
    ]
    result = subprocess.run(
        command, capture_output=True, text=True, encoding="utf-8", errors="replace"
    )
    if result.returncode != 0:
        return None

    for line in result.stdout.splitlines():
        parts = line.split()
        if len(parts) < 6 or parts[1] != topic:
            continue
        current = 0 if parts[3] == "-" else int(parts[3])
        log_end = int(parts[4])
        lag = log_end if parts[5] == "-" else int(parts[5])
        return current, log_end, lag

    return None


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--group", default=GROUP_DECISION)
    parser.add_argument("--topic", default=TOPIC_VACANCIES)
    parser.add_argument("--interval", type=float, default=3.0)
    parser.add_argument("--expected", type=int, default=200)
    parser.add_argument("--max-seconds", type=float, default=900)
    parser.add_argument("--out", default=str(RESULTS / "lag.csv"))
    args = parser.parse_args()

    RESULTS.mkdir(parents=True, exist_ok=True)
    out = Path(args.out)

    with out.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.writer(handle)
        writer.writerow(["elapsed_s", "current_offset", "log_end", "lag"])
        started = time.monotonic()
        zero_samples = 0
        while True:
            elapsed = time.monotonic() - started
            state = read_group(args.group, args.topic)
            if state is None:
                print(f"elapsed={elapsed:.0f}s группа пока не читает топик")
            else:
                current, log_end, lag = state
                writer.writerow([f"{elapsed:.1f}", current, log_end, lag])
                handle.flush()
                print(
                    f"elapsed={elapsed:.0f}s прочитано={current} "
                    f"в топике={log_end} lag={lag}"
                )
                zero_samples = zero_samples + 1 if (log_end >= args.expected and lag == 0) else 0
                if zero_samples >= 2:
                    break
            if elapsed > args.max_seconds:
                print("достигнут лимит времени")
                return 1
            time.sleep(args.interval)
    print(f"файл: {out}")

    return 0


if __name__ == "__main__":
    main()
