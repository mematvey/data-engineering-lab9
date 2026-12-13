from __future__ import annotations

import argparse
import csv
import time

from common import (
    GROUP_DECISION,
    MODEL_NAME,
    OUTPUTS,
    TOPIC_ANSWERS,
    TOPIC_VACANCIES,
    make_consumer,
    make_producer,
    now_iso,
)
from regex_rules import classify


def progress_writer():
    OUTPUTS.mkdir(parents=True, exist_ok=True)
    path = OUTPUTS / "decision_progress.csv"
    exists = path.exists()
    handle = path.open("a", encoding="utf-8", newline="")
    writer = csv.writer(handle)
    if not exists:
        writer.writerow(["run", "i", "vacancy_id", "grade", "work_format", "started_s", "elapsed_s"])

    return handle, writer


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--run", type=int, default=1)
    parser.add_argument("--limit", type=int, default=0)
    parser.add_argument("--sleep", type=float, default=1.5)
    args = parser.parse_args()

    consumer = make_consumer(TOPIC_VACANCIES, GROUP_DECISION, client_id=f"decision-{args.run}")
    producer = make_producer()
    handle, writer = progress_writer()
    started = time.monotonic()
    count = 0

    print(
        f"run={args.run} группа={GROUP_DECISION} топик={TOPIC_VACANCIES} "
        f"пауза={args.sleep} с"
    )

    try:
        for message in consumer:
            vacancy = message.value
            processing_started = time.monotonic() - started
            result = classify(vacancy["name"], vacancy["description"])
            time.sleep(args.sleep)

            answer = {
                "vacancy_id": int(vacancy["vacancy_id"]),
                "grade": result["grade"],
                "work_format": result["work_format"],
                "model": MODEL_NAME,
                "answered_at": now_iso(),
            }
            producer.send(TOPIC_ANSWERS, answer).get(timeout=10)
            consumer.commit()

            count += 1
            elapsed = time.monotonic() - started
            writer.writerow(
                [
                    args.run,
                    count,
                    answer["vacancy_id"],
                    answer["grade"],
                    answer["work_format"],
                    f"{processing_started:.3f}",
                    f"{elapsed:.3f}",
                ]
            )
            handle.flush()
            print(
                f"run={args.run} i={count} vacancy_id={answer['vacancy_id']} "
                f"grade={answer['grade']} format={answer['work_format']} "
                f"elapsed={elapsed:.1f}s"
            )
            if args.limit and count >= args.limit:
                break
    except KeyboardInterrupt:
        print("остановлен вручную")
    finally:
        handle.close()
        producer.flush()
        producer.close()
        consumer.close()

    print(f"run={args.run} обработано {count}")

    return 0


if __name__ == "__main__":
    main()
