import json
import pyarrow as pa
from common import RUN_ID, TABLE, catalog, consumer, log, validate


def main():
    table = catalog().load_table(TABLE)
    client = consumer('sink')
    client.subscribe(['answers'])
    log('sink', 'started', group=f'sink-{RUN_ID}')
    try:
        while True:
            msg = client.poll(1)
            if msg is None:
                continue
            if msg.error():
                raise RuntimeError(msg.error())
            answer = json.loads(msg.value())
            validate(answer, 'answers')
            if answer['run_id'] == RUN_ID:
                table.refresh()
                data = pa.Table.from_pylist([answer], schema=table.schema().as_arrow())
                table.upsert(data, join_cols=['run_id','vacancy_id'])
                log('sink', 'written', vacancy_id=answer['vacancy_id'], answer_offset=msg.offset(),
                    source_offset=answer['source_offset'], snapshot_id=table.current_snapshot().snapshot_id)
            # If the process dies after upsert, replay writes the same key, not a duplicate.
            client.commit(message=msg, asynchronous=False)
    finally:
        client.close()


if __name__ == '__main__':
    main()
