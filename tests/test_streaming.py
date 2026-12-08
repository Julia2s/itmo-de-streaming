import json
import unittest
from unittest.mock import patch

import jsonschema
import pyarrow as pa
from pyiceberg.catalog import load_catalog
from tempfile import TemporaryDirectory
from common import ANSWER_SCHEMA, validate
from model import chunks, classify


class StreamingTest(unittest.TestCase):
    def test_chunks_preserve_all_characters(self):
        text = 'ёx' * 5001
        self.assertEqual(''.join(chunks(text)), text)
        self.assertTrue(all(len(part) <= 4000 for part in chunks(text)))

    def test_chunk_aggregation(self):
        responses = []
        for label in ['офис', 'удалённо', 'гибрид']:
            responses.append(({'answers': {'grade': {'probabilities': {'junior': .1, 'middle': .2, 'senior': .6, 'lead': .1}},
                                          'work_format': {'choice': label}}}, 1.))
        with patch('model.request', side_effect=responses):
            result = classify({'name': 'DevOps', 'description': 'x' * 10000}, 'chunks')
        self.assertEqual(result, {'grade': 'senior', 'work_format': 'гибрид', 'inference_seconds': 3.})

    def test_answer_schema_rejects_invalid_labels(self):
        row = {'vacancy_id': 1, 'grade': 'senior', 'work_format': 'удалённо', 'model': 'test',
               'answered_at': '2026-12-08T10:00:01+00:00', 'run_id': 'test',
               'sent_at': '2026-12-08T10:00:00+00:00', 'inference_seconds': 1., 'source_offset': 0}
        validate(row, 'answers')
        with self.assertRaises(jsonschema.ValidationError):
            validate(dict(row, grade='unknown'), 'answers')

    def test_sink_upsert_survives_replay(self):
        with TemporaryDirectory() as temp:
            cat = load_catalog('test', type='sql', uri=f'sqlite:///{temp}/catalog.db', warehouse=f'file://{temp}/warehouse')
            cat.create_namespace('streaming')
            table = cat.create_table('streaming.answers', ANSWER_SCHEMA)
            base = {'vacancy_id': 1, 'grade': 'senior', 'work_format': 'офис', 'model': 'test',
                    'answered_at': '2026-12-08T10:00:01+00:00', 'run_id': 'a',
                    'sent_at': '2026-12-08T10:00:00+00:00', 'inference_seconds': 1., 'source_offset': 0}
            for row in [base, base, dict(base, run_id='b')]:
                table.upsert(pa.Table.from_pylist([row], schema=table.schema().as_arrow()), join_cols=['run_id', 'vacancy_id'])
            self.assertEqual(table.scan().count(), 2)


if __name__ == '__main__':
    unittest.main()
