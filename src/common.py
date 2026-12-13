from __future__ import annotations

import json
import os
from datetime import datetime
from pathlib import Path

ROOT = Path(__file__).absolute().parent.parent


def load_local_env(path: Path) -> None:
    if not path.exists():
        return

    for line in path.read_text(encoding="utf-8-sig").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        os.environ.setdefault(key.strip(), value.strip().strip('"'))


load_local_env(ROOT / ".env")


def _path(name: str, default: str) -> Path:
    value = Path(os.environ.get(name, default))

    return value if value.is_absolute() else (ROOT / value).resolve()


KAFKA = os.environ.get("HW9_KAFKA_BOOTSTRAP", "127.0.0.1:9092")
API_VERSION = (3, 6, 0)
KAFKA_CONTAINER = os.environ.get("HW9_KAFKA_CONTAINER", "kafka-hw9")
TOPIC_VACANCIES = "vacancies"
TOPIC_ANSWERS = "answers"
GROUP_DECISION = "hw9-decision"
GROUP_SINK = "hw9-sink"
MODEL_NAME = "regex-rules-v2"

S3_ENDPOINT = os.environ.get("HW9_S3_ENDPOINT", "http://localhost:9100")
S3_REGION = "us-east-1"
BUCKET = os.environ.get("HW9_BUCKET", "hw8-lake")
WAREHOUSE = os.environ.get("HW9_WAREHOUSE", f"s3://{BUCKET}/warehouse")
CATALOG_NAME = "hw8"
CATALOG_DB = _path("HW9_CATALOG_DB", "..\\task8\\catalog\\hw8.db")
ANSWERS_TABLE = "answers.decisions_v2"
ANSWER_COLUMNS = ("vacancy_id", "grade", "work_format", "model", "answered_at")

RESULTS = ROOT / "results"
OUTPUTS = ROOT / "outputs"


def now_iso() -> str:
    return datetime.now().astimezone().isoformat(timespec="seconds")


def fmt_int(value) -> str:
    return f"{int(value):,}".replace(",", " ")


def credentials() -> tuple[str, str]:
    access = os.environ.get("RUSTFS_ACCESS_KEY")
    secret = os.environ.get("RUSTFS_SECRET_KEY")
    if not access or not secret:
        raise RuntimeError("Укажи RUSTFS_ACCESS_KEY и RUSTFS_SECRET_KEY в .env")

    return access, secret


def catalog():
    from pyiceberg.catalog import load_catalog

    CATALOG_DB.parent.mkdir(parents=True, exist_ok=True)
    access, secret = credentials()

    return load_catalog(
        CATALOG_NAME,
        **{
            "type": "sql",
            "uri": f"sqlite:///{CATALOG_DB.as_posix()}",
            "warehouse": WAREHOUSE,
            "s3.endpoint": S3_ENDPOINT,
            "s3.access-key-id": access,
            "s3.secret-access-key": secret,
            "s3.region": S3_REGION,
            "py-io-impl": "pyiceberg.io.pyarrow.PyArrowFileIO",
        },
    )


def s3_client():
    import boto3
    from botocore.config import Config

    access, secret = credentials()

    return boto3.client(
        "s3",
        endpoint_url=S3_ENDPOINT,
        region_name=S3_REGION,
        aws_access_key_id=access,
        aws_secret_access_key=secret,
        config=Config(retries={"max_attempts": 5}, connect_timeout=10, read_timeout=120),
    )


def ensure_bucket() -> None:
    client = s3_client()

    try:
        client.head_bucket(Bucket=BUCKET)
    except Exception:
        client.create_bucket(Bucket=BUCKET)


def ensure_namespace(cat, name: str) -> None:
    from pyiceberg.exceptions import NamespaceAlreadyExistsError

    try:
        cat.create_namespace(name)
    except NamespaceAlreadyExistsError:
        pass


def make_producer():
    from kafka import KafkaProducer

    return KafkaProducer(
        bootstrap_servers=KAFKA,
        value_serializer=lambda value: json.dumps(value, ensure_ascii=False).encode("utf-8"),
        acks="all",
        linger_ms=0,
        api_version=API_VERSION,
    )


def make_consumer(
    topic: str, group: str, client_id: str | None = None, max_poll_records: int = 1
):
    from kafka import KafkaConsumer

    return KafkaConsumer(
        topic,
        bootstrap_servers=KAFKA,
        group_id=group,
        client_id=client_id or group,
        auto_offset_reset="earliest",
        enable_auto_commit=False,
        max_poll_records=max_poll_records,
        session_timeout_ms=10000,
        heartbeat_interval_ms=3000,
        api_version=API_VERSION,
        value_deserializer=lambda value: json.loads(value.decode("utf-8")),
    )
