from __future__ import annotations

import argparse
import csv
import time

from common import (
    ANSWER_COLUMNS,
    ANSWERS_TABLE,
    GROUP_SINK,
    OUTPUTS,
    TOPIC_ANSWERS,
    catalog,
    make_consumer,
)


def progress_writer():
    OUTPUTS.mkdir(parents=True, exist_ok=True)
    path = OUTPUTS / "sink_progress.csv"
    exists = path.exists()
    handle = path.open("a", encoding="utf-8", newline="")
    writer = csv.writer(handle)
    if not exists:
        writer.writerow(["elapsed_s", "total", "skipped"])

    return handle, writer


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--expected", type=int, default=200)
    parser.add_argument("--idle", type=float, default=10.0)
    args = parser.parse_args()

    cat = catalog()
    table = cat.load_table(ANSWERS_TABLE)
    existing = set(
        table.scan(selected_fields=("vacancy_id",)).to_arrow()["vacancy_id"].to_pylist()
    )
    print(f"таблица {ANSWERS_TABLE}, уже строк: {len(existing)}")

    consumer = make_consumer(TOPIC_ANSWERS, GROUP_SINK, client_id="sink", max_poll_records=50)
    handle, writer = progress_writer()
    started = time.monotonic()
    last_message = started
    buffer = []
    skipped = 0

    def flush() -> None:
        nonlocal skipped
        if not buffer:
            return
        fresh = []
        fresh_ids = set()

        for answer in buffer:
            vacancy_id = int(answer["vacancy_id"])
            if vacancy_id in existing or vacancy_id in fresh_ids:
                skipped += 1
                continue
            fresh_ids.add(vacancy_id)
            fresh.append(answer)
        if fresh:
            import pyarrow as pa

            arrow = pa.table(
                {column: [item[column] for item in fresh] for column in ANSWER_COLUMNS}
            ).cast(table.schema().as_arrow())
            table.append(arrow)
            existing.update(fresh_ids)
        consumer.commit()
        elapsed = time.monotonic() - started
        writer.writerow([f"{elapsed:.1f}", len(existing), skipped])
        handle.flush()
        print(f"записано {len(existing)}, пропущено дублей {skipped}, elapsed={elapsed:.1f}s")
        buffer.clear()

    try:
        while True:
            records = consumer.poll(timeout_ms=1000)
            for messages in records.values():
                for message in messages:
                    buffer.append(message.value)
                    last_message = time.monotonic()
            if buffer and (len(buffer) >= 10 or time.monotonic() - last_message > 2):
                flush()
            if args.expected and len(existing) >= args.expected and time.monotonic() - last_message > args.idle:
                flush()
                break
    except KeyboardInterrupt:
        print("остановлен вручную")
    finally:
        handle.close()
        consumer.close()

    print(f"итого в {ANSWERS_TABLE}: {len(existing)}, дублей пропущено: {skipped}")

    return 0


if __name__ == "__main__":
    main()
