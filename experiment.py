"""Compare full descriptions and chunks before the Kafka run."""
import json
from common import REPORT, MODEL, save, log
from model import chunks, request


def main():
    rows = json.loads((REPORT/'vacancies.json').read_text(encoding='utf-8'))
    selected = sorted(rows, key=lambda r: (len(r['description']), r['vacancy_id']), reverse=True)[:20]
    results = []
    # Warm up before timing the experiment.
    request('Название: Senior DevOps. Описание: Полностью удалённая работа.', only_format=True)
    for vacancy in selected:
        record = {'vacancy_id': vacancy['vacancy_id'], 'description_chars': len(vacancy['description'])}
        state = f"Название: {vacancy['name']}\nОписание: {vacancy['description']}"
        full, elapsed = request(state, only_format=True)
        parts = []
        chunk_seconds = 0.
        for part in chunks(vacancy['description']):
            raw, duration = request(f"Название: {vacancy['name']}\nОписание: {part}", only_format=True)
            parts.append(raw)
            chunk_seconds += duration
        labels = [p['answers']['work_format']['choice'] for p in parts]
        merged = 'гибрид' if 'гибрид' in labels else 'удалённо' if 'удалённо' in labels else 'офис' if 'офис' in labels else 'не указано'
        record.update(full_answer=full['answers']['work_format']['choice'], chunk_answer=merged,
            full_seconds=elapsed, chunk_seconds=chunk_seconds, full_response=full,
            chunk_responses=parts, chunks=len(parts), time_ratio=chunk_seconds/elapsed)
        record['changed'] = record['full_answer'] != record['chunk_answer']
        results.append(record)
        save('experiment.json', {'model': MODEL, 'results': results})
        log('experiment', 'compared', vacancy_id=vacancy['vacancy_id'], changed=record['changed'],
            full_seconds=elapsed, chunk_seconds=chunk_seconds)
    full_total = sum(r['full_seconds'] for r in results)
    chunks_total = sum(r['chunk_seconds'] for r in results)
    save('experiment.json', {'model': MODEL, 'count': len(results), 'changed': sum(r['changed'] for r in results),
        'total_full_seconds': full_total, 'total_chunk_seconds': chunks_total,
        'time_ratio': chunks_total/full_total, 'results': results})


if __name__ == '__main__':
    main()
