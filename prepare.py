"""Enrich the existing Silver and select the streaming input batch."""
import hashlib
import json
from collections import Counter, defaultdict
from pathlib import Path

import pyarrow as pa
from pyiceberg.expressions import EqualTo
from pyiceberg.types import StringType
from common import ANSWER_SCHEMA, RUN_ID, TABLE, catalog, save, log


def fingerprint(rows):
    return Counter(json.dumps(r, sort_keys=True, ensure_ascii=False, default=str) for r in rows)


def main():
    cat = catalog()
    silver = cat.load_table('silver.devops_vacancies')
    original = silver.scan().to_arrow()
    before = silver.current_snapshot().snapshot_id
    gold = cat.load_table('gold.skill_salary')
    gold_before = gold.current_snapshot().snapshot_id
    if 'description' not in original.column_names or 'name' not in original.column_names:
        bronze = cat.load_table('bronze.vacancies')
        fields = ['source', 'vacancy_id', 'snapshot_date', 'published_at', 'role',
                  'salary_from', 'salary_to', 'currency', 'gross', 'key_skills']
        raw_names = {k: k+'_raw' if k in ('snapshot_date','published_at','salary_from','salary_to','gross') else k for k in fields}
        candidates = defaultdict(set)
        for batch in bronze.scan(row_filter=EqualTo('role', 'DevOps-инженер')).select(*fields, 'name', 'description').to_arrow_batch_reader():
            for row in batch.to_pylist():
                row['currency'] = (row['currency'] if row['currency'] != '' else 'RUB').strip().upper()
                candidates[tuple(row[k] for k in fields)].add((row['name'], row['description']))
        enriched = []
        for row in original.to_pylist():
            matches = candidates[tuple(row[raw_names[k]] for k in fields)]
            if len(matches) != 1:
                raise ValueError(f'Ambiguous/missing Bronze match: {row["vacancy_id"]}, {len(matches)}')
            name, description = next(iter(matches))
            enriched.append(dict(row, name=name, description=description))
        with silver.update_schema() as schema:
            if 'name' not in original.column_names:
                schema.add_column('name', StringType())
            if 'description' not in original.column_names:
                schema.add_column('description', StringType())
        silver.overwrite(pa.Table.from_pylist(enriched, schema=silver.schema().as_arrow()),
                         snapshot_properties={'reason': 'add name and description for streaming HW'})
    silver.refresh()
    current = silver.scan().to_arrow()
    assert fingerprint(original.to_pylist()) == fingerprint(current.select(original.column_names).to_pylist())
    assert cat.load_table('gold.skill_salary').current_snapshot().snapshot_id == gold_before
    save('silver-enrichment.json', {'table': silver.name(), 'before_snapshot_id': before,
         'after_snapshot_id': silver.current_snapshot().snapshot_id, 'rows': len(current),
         'old_columns_unchanged': True, 'gold_snapshot_id': gold_before, 'gold_snapshot_unchanged': True,
         'fields': current.column_names})

    ordered = sorted(current.to_pylist(), key=lambda r: (r['published_at'], int(r['vacancy_id'])), reverse=True)
    seen = set()
    selected = []
    for row in ordered:
        description = row['description']
        if description in seen:
            continue
        seen.add(description)
        selected.append({'vacancy_id': int(row['vacancy_id']), 'name': row['name'],
                         'description': description, 'published_at': row['published_at'].isoformat()})
        if len(selected) == 150:
            break
    assert len(selected) == 150
    assert len({r['vacancy_id'] for r in selected}) == 150, 'Repeated vacancy_id requires source investigation'
    save('vacancies.json', selected)
    save('selection.json', {'run_id': RUN_ID, 'silver_snapshot_id': silver.current_snapshot().snapshot_id,
        'silver_rows': len(current), 'selected': len(selected), 'unique_descriptions': len(seen),
        'order': ['published_at DESC', 'int(vacancy_id) DESC', 'distinct description', 'limit 150'],
        'ids': [r['vacancy_id'] for r in selected],
        'max_description_chars': max(len(r['description']) for r in selected),
        'max_description_utf8_bytes': max(len(r['description'].encode()) for r in selected)})
    cat.create_namespace_if_not_exists('streaming')
    if not cat.table_exists(TABLE):
        cat.create_table(TABLE, ANSWER_SCHEMA, properties={'format-version': '2'})
    log('setup', 'prepared', count=len(selected), silver_snapshot=silver.current_snapshot().snapshot_id)


if __name__ == '__main__':
    main()
