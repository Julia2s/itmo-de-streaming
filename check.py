"""Verify final ID sets and export answers directly from Iceberg."""
import csv
import json
from collections import Counter
from datetime import datetime
from common import ANSWER_SCHEMA, REPORT, RUN_ID, TABLE, answers, catalog, save, validate


def main():
    expected = json.loads((REPORT/'vacancies.json').read_text(encoding='utf-8'))
    rows = sorted(answers(), key=lambda r:r['vacancy_id'])
    counts = Counter(r['vacancy_id'] for r in rows)
    missing = sorted({r['vacancy_id'] for r in expected}-set(counts))
    extra = sorted(set(counts)-{r['vacancy_id'] for r in expected})
    duplicates = [key for key,value in counts.items() if value != 1]
    result = {'run_id': RUN_ID, 'expected': len(expected), 'actual': len(rows),
              'missing': missing, 'extra': extra, 'duplicates': duplicates,
              'status': 'passed' if len(rows)==len(expected)>=150 and not (missing or extra or duplicates) else 'failed'}
    restart = json.loads((REPORT/'restart.json').read_text(encoding='utf-8-sig'))
    events = [json.loads(line) for line in (REPORT/'decision.jsonl').read_text(encoding='utf-8').splitlines()]
    starts = [i for i,event in enumerate(events) if event['event']=='started']
    if len(starts) < 2:
        raise AssertionError('No recorded Decision Service restart')
    resumed = next(event for event in events[starts[-1]+1:] if event['event']=='inference_started')
    result['resume_offset'] = resumed['offset']
    result['expected_resume_offset'] = restart['expected_resume_offset']
    result['pause_seconds'] = restart['pause_seconds']
    assert result['resume_offset'] == result['expected_resume_offset']
    assert restart['pause_seconds'] >= 120 and 70 <= restart['iceberg_rows_at_stop'] <= 80
    for row in rows:
        validate(row, 'answers')
    if rows:
        beginning = min(datetime.fromisoformat(r['sent_at']) for r in rows)
        sink = [json.loads(line) for line in (REPORT/'sink.jsonl').read_text(encoding='utf-8').splitlines()]
        end = max(datetime.fromisoformat(r['at']) for r in sink if r['event']=='written')
        result['elapsed_seconds'] = (end-beginning).total_seconds()
        result['vacancies_per_minute_including_pause'] = len(rows)*60/result['elapsed_seconds']
        result['vacancies_per_minute_excluding_pause'] = len(rows)*60/(result['elapsed_seconds']-restart['pause_seconds'])
        result['mean_inference_seconds'] = sum(r['inference_seconds'] for r in rows)/len(rows)
    save('integrity.json', result)
    if result['status'] != 'passed':
        raise AssertionError(result)
    with (REPORT/'answers.csv').open('w',encoding='utf-8',newline='') as stream:
        writer=csv.DictWriter(stream, fieldnames=ANSWER_SCHEMA.names, lineterminator='\n')
        writer.writeheader()
        writer.writerows(rows)
    table=catalog().load_table(TABLE)
    save('answers-table.json', {'table': TABLE, 'location': table.location(),
        'schema': table.schema().model_dump(), 'partition_spec': table.spec().model_dump(),
        'snapshot_id': table.current_snapshot().snapshot_id,
        'snapshots': [s.model_dump() for s in table.metadata.snapshots]})
    print(json.dumps(result,ensure_ascii=False))


if __name__ == '__main__':
    main()
