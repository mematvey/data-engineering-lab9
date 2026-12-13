from __future__ import annotations

import argparse

from pyiceberg.exceptions import NoSuchTableError

from common import (
    ANSWERS_TABLE,
    BUCKET,
    WAREHOUSE,
    catalog,
    ensure_bucket,
    ensure_namespace,
    s3_client,
)


def answers_schema():
    from pyiceberg.schema import Schema
    from pyiceberg.types import IntegerType, NestedField, StringType

    return Schema(
        NestedField(1, "vacancy_id", IntegerType(), required=False),
        NestedField(2, "grade", StringType(), required=False),
        NestedField(3, "work_format", StringType(), required=False),
        NestedField(4, "model", StringType(), required=False),
        NestedField(5, "answered_at", StringType(), required=False),
    )


def drop_table_and_files(cat) -> None:
    try:
        location = cat.load_table(ANSWERS_TABLE).location()
    except NoSuchTableError:
        location = None

    try:
        cat.drop_table(ANSWERS_TABLE)
    except NoSuchTableError:
        pass
    if not location:
        return
    prefix = location.removeprefix("s3://").split("/", 1)[1] + "/"
    client = s3_client()
    keys = []

    for page in client.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix=prefix):
        keys.extend(obj["Key"] for obj in page.get("Contents", []))

    for i in range(0, len(keys), 100):
        client.delete_objects(
            Bucket=BUCKET, Delete={"Objects": [{"Key": key} for key in keys[i : i + 100]]}
        )
    print(f"удалил {ANSWERS_TABLE} и {len(keys)} объектов")


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--reset", action="store_true")
    args = parser.parse_args()

    ensure_bucket()
    cat = catalog()
    ensure_namespace(cat, "answers")

    if args.reset:
        drop_table_and_files(cat)

    try:
        table = cat.load_table(ANSWERS_TABLE)
    except NoSuchTableError:
        table = cat.create_table(
            ANSWERS_TABLE,
            schema=answers_schema(),
            location=f"{WAREHOUSE}/{ANSWERS_TABLE.replace('.', '/')}",
        )
        print("создал таблицу", ANSWERS_TABLE)

    table = cat.load_table(ANSWERS_TABLE)
    print(f"таблица: {table.name()}")
    print(f"расположение: {table.location()}")
    print(f"строк: {table.scan().count()}")
    print(f"колонки: {', '.join(f'{field.name} {field.field_type}' for field in table.schema().fields)}")

    return 0


if __name__ == "__main__":
    main()
