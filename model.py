import os
import time


_client = None

GRADES = {'junior': 'Начинающий специалист, мало опыта, работа под руководством.',
          'middle': 'Самостоятельный специалист с практическим опытом.',
          'senior': 'Старший эксперт, сложные системы, архитектура и наставничество.',
          'lead': 'Технический лидер или руководитель команды.'}
FORMATS = {'офис': 'Работа из офиса, постоянное личное присутствие.',
           'гибрид': 'Сочетание офиса и удалённой работы.',
           'удалённо': 'Дистанционная работа, remote, можно работать из дома.',
           'не указано': 'Формат работы в тексте не определён.'}


def chunks(text, size=4000):
    return [text[i:i+size] for i in range(0, len(text), size)] or ['Описание отсутствует.']


def request(state, only_format=False):
    global _client
    if _client is None:
        from vendor.tdecision_adapter import TDecisionClient
        _client = TDecisionClient(url=os.getenv('MODEL_URL', 'http://host.docker.internal:30000'),
            model_path='data/models/tokenizer', backend='llama', concurrency=1, timeout=600)
    questions = {'work_format': {'type': 'choice',
        'instructions': 'Какой формат работы предлагается кандидату? Не путай обязанности DevOps по удалённому доступу с форматом работы.',
        'criteria': FORMATS}}
    if not only_format:
        questions['grade'] = {'type': 'choice',
            'instructions': 'Определи грейд специалиста по названию, требованиям, опыту и обязанностям. Выбери наиболее подходящий вариант.',
            'criteria': GRADES}
    start = time.monotonic()
    result = _client.decide({'state': state, 'questions': questions})
    if 'answers' not in result:
        raise ValueError(result)
    for key, question in questions.items():
        if result['answers'][key]['choice'] not in question['criteria']:
            raise ValueError(f'Invalid model choice: {result}')
    return result, time.monotonic()-start


def classify(vacancy, mode):
    descriptions = chunks(vacancy['description']) if mode == 'chunks' else [vacancy['description']]
    grade_scores = dict.fromkeys(GRADES, 0.)
    formats = []
    duration = 0.
    for text in descriptions:
        raw, elapsed = request(f"Название: {vacancy['name']}\nОписание: {text}")
        duration += elapsed
        answer = raw['answers']
        formats.append(answer['work_format']['choice'])
        for grade in GRADES:
            grade_scores[grade] += answer['grade']['probabilities'].get(grade, 0.)
    work_format = 'гибрид' if 'гибрид' in formats else 'удалённо' if 'удалённо' in formats else 'офис' if 'офис' in formats else 'не указано'
    return {'grade': max(grade_scores, key=grade_scores.get), 'work_format': work_format,
            'inference_seconds': duration}
