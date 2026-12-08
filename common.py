import json
import os
import re
from datetime import datetime, timezone
from pathlib import Path

import jsonschema
import pyarrow as pa
from confluent_kafka import Consumer, Producer
from pyiceberg.catalog import load_catalog

RUN_ID = os.getenv('RUN_ID', 'stream-001')
if not re.fullmatch(r'[a-zA-Z0-9_-]+', RUN_ID):
    raise ValueError('Invalid RUN_ID')
REPORT = Path('report') / RUN_ID
TABLE = 'streaming.answers'
BROKER = os.getenv('KAFKA_BOOTSTRAP', 'kafka:9092')
MODEL = os.getenv('MODEL', 'T-Decision-1-2B-Q4_K_M')
ANSWER_SCHEMA = pa.schema([
    ('vacancy_id', pa.int64()), ('grade', pa.string()), ('work_format', pa.string()),
    ('model', pa.string()), ('answered_at', pa.string()), ('run_id', pa.string()),
    ('sent_at', pa.string()), ('inference_seconds', pa.float64()), ('source_offset', pa.int64()),
])


def now():
    return datetime.now(timezone.utc).isoformat(timespec='milliseconds')


def save(name, value):
    REPORT.mkdir(parents=True, exist_ok=True)
    (REPORT / name).write_text(json.dumps(value, ensure_ascii=False, indent=2, default=str) + '\n', encoding='utf-8')


def log(service, event, **fields):
    REPORT.mkdir(parents=True, exist_ok=True)
    record = dict(at=now(), event=event, **fields)
    line = json.dumps(record, ensure_ascii=False, default=str)
    print(line, flush=True)
    with (REPORT / f'{service}.jsonl').open('a', encoding='utf-8') as stream:
        stream.write(line + '\n')


def encode(value):
    return json.dumps(value, ensure_ascii=False).encode('utf-8')


def validate(value, topic):
    schema = json.loads((Path('schemas') / f'{topic}.json').read_text(encoding='utf-8'))
    jsonschema.validate(value, schema, format_checker=jsonschema.FormatChecker())


def catalog():
    db = Path(os.environ['ICEBERG_DB'])
    if not db.is_file():
        raise FileNotFoundError(f'Existing HW6 catalog is missing: {db}')
    return load_catalog('homework', type='sql', uri=f'sqlite:///{db}',
        warehouse=os.environ['ICEBERG_WAREHOUSE'], **{
            's3.endpoint': os.environ['S3_ENDPOINT'],
            's3.access-key-id': os.environ['S3_ACCESS_KEY'],
            's3.secret-access-key': os.environ['S3_SECRET_KEY'],
            's3.region': 'us-east-1', 's3.force-virtual-addressing': 'false'})


def answers():
    table = catalog().load_table(TABLE)
    from pyiceberg.expressions import EqualTo
    return table.scan(row_filter=EqualTo('run_id', RUN_ID)).to_arrow().to_pylist()


def consumer(group):
    return Consumer({'bootstrap.servers': BROKER, 'group.id': f'{group}-{RUN_ID}',
        'enable.auto.commit': False, 'auto.offset.reset': 'earliest',
        'isolation.level': 'read_committed', 'max.poll.interval.ms': 1800000})


def producer(**kwargs):
    return Producer({'bootstrap.servers': BROKER, 'enable.idempotence': True, 'acks': 'all', **kwargs})


def topics():
    from confluent_kafka.admin import AdminClient, NewTopic
    from confluent_kafka import KafkaException, KafkaError
    client = AdminClient({'bootstrap.servers': BROKER})
    requests = [NewTopic(t, num_partitions=1, replication_factor=1,
                config={'retention.ms': '604800000'}) for t in ('vacancies', 'answers')]
    for name, future in client.create_topics(requests).items():
        try:
            future.result()
        except KafkaException as exc:
            if exc.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
                raise
    log('setup', 'topics_ready', topics=['vacancies', 'answers'])
