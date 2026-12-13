from __future__ import annotations

import argparse
import time

from kafka.admin import KafkaAdminClient, NewTopic

from common import API_VERSION, KAFKA, TOPIC_ANSWERS, TOPIC_VACANCIES


def wait_for_topics(admin: KafkaAdminClient, topics: set[str], *, present: bool) -> None:
    deadline = time.monotonic() + 30

    while time.monotonic() < deadline:
        existing = set(admin.list_topics())
        ready = topics <= existing if present else topics.isdisjoint(existing)
        if ready:
            return
        time.sleep(0.5)
    raise RuntimeError(f"Kafka не обновила список топиков: {', '.join(sorted(topics))}")


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--reset", action="store_true")
    args = parser.parse_args()
    topics = {TOPIC_VACANCIES, TOPIC_ANSWERS}

    admin = KafkaAdminClient(bootstrap_servers=KAFKA, client_id="hw9-setup", api_version=API_VERSION)

    try:
        existing = topics.intersection(admin.list_topics())
        if args.reset and existing:
            admin.delete_topics(sorted(existing))
            wait_for_topics(admin, existing, present=False)
            print("удалил топики:", ", ".join(sorted(existing)))
            existing.clear()

        missing = sorted(topics - existing)
        if missing:
            admin.create_topics([NewTopic(name, num_partitions=1, replication_factor=1) for name in missing])
        wait_for_topics(admin, topics, present=True)
        print("топики:", ", ".join(sorted(admin.list_topics())))
    finally:
        admin.close()

    return 0


if __name__ == "__main__":
    main()
