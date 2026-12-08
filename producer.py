import json
from common import REPORT, RUN_ID, encode, log, now, producer, save, validate


def main():
    if (REPORT/'producer.done.json').exists():
        raise ValueError('This run was already sent; use a new RUN_ID for another experiment')
    rows = json.loads((REPORT/'vacancies.json').read_text(encoding='utf-8'))
    client = producer()
    log('producer', 'started', count=len(rows))
    for row in rows:
        event = {k: row[k] for k in ('vacancy_id','name','description')}
        event.update(sent_at=now(), run_id=RUN_ID)
        validate(event, 'vacancies')
        delivered = []
        client.produce('vacancies', key=str(row['vacancy_id']), value=encode(event),
                       on_delivery=lambda error, msg: delivered.append((error, msg)))
        if client.flush(30) or not delivered or delivered[0][0]:
            raise RuntimeError(f'Delivery failed: {delivered}')
        log('producer', 'sent', vacancy_id=row['vacancy_id'], offset=delivered[0][1].offset(), sent_at=event['sent_at'])
    save('producer.done.json', {'count': len(rows), 'finished_at': now()})


if __name__ == '__main__':
    main()
