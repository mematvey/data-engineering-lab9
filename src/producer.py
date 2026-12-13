from __future__ import annotations

import argparse

import pandas as pd

from common import RESULTS, TOPIC_VACANCIES, make_producer, now_iso


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--limit", type=int, default=0)
    args = parser.parse_args()

    batch = pd.read_csv(RESULTS / "batch.csv")
    if args.limit:
        batch = batch.head(args.limit)
    batch["description"] = batch["description"].fillna("").astype(str)

    producer = make_producer()
    total = 0

    for row in batch.itertuples(index=False):
        message = {
            "vacancy_id": int(row.vacancy_id),
            "name": str(row.name),
            "description": row.description,
            "sent_at": now_iso(),
        }
        producer.send(TOPIC_VACANCIES, message).get(timeout=10)
        total += 1
        if total % 25 == 0 or total == len(batch):
            print(f"отправлено {total} из {len(batch)}")
    producer.flush()
    producer.close()
    print(f"готово, в топик {TOPIC_VACANCIES} ушло {total} сообщений")

    return 0


if __name__ == "__main__":
    main()
