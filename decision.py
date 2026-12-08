import json
from confluent_kafka import TopicPartition
from common import REPORT, RUN_ID, MODEL, consumer, encode, log, now, producer, validate
from model import classify


def main():
    config = json.loads((REPORT/'decision-mode.json').read_text(encoding='utf-8'))
    client = consumer('decision')
    output = producer(**{'transactional.id': f'decision-{RUN_ID}', 'transaction.timeout.ms': 60000})
    output.init_transactions(30)
    client.subscribe(['vacancies'])
    log('decision', 'started', group=f'decision-{RUN_ID}', model=MODEL, mode=config['mode'])
    try:
        while True:
            msg = client.poll(1)
            if msg is None:
                continue
            if msg.error():
                raise RuntimeError(msg.error())
            event = json.loads(msg.value())
            validate(event, 'vacancies')
            if event['run_id'] != RUN_ID:
                client.commit(message=msg, asynchronous=False)
                continue
            log('decision', 'inference_started', vacancy_id=event['vacancy_id'], offset=msg.offset())
            result = classify(event, config['mode'])
            answer = dict(vacancy_id=event['vacancy_id'], **result, model=MODEL, answered_at=now(),
                          run_id=RUN_ID, sent_at=event['sent_at'], source_offset=msg.offset())
            validate(answer, 'answers')
            output.begin_transaction()
            try:
                output.produce('answers', key=str(event['vacancy_id']), value=encode(answer))
                output.send_offsets_to_transaction([TopicPartition(msg.topic(), msg.partition(), msg.offset()+1)],
                                                    client.consumer_group_metadata(), 30)
                output.commit_transaction(30)
            except BaseException:
                output.abort_transaction(30)
                raise
            log('decision', 'answered', vacancy_id=event['vacancy_id'], source_offset=msg.offset(), **result)
    finally:
        client.close()


if __name__ == '__main__':
    main()
