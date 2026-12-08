# Потоковая обработка DevOps-вакансий

Kafka-конвейер с T-Decision-1-2B для определения грейда и формата работы с сохранением ответов в Iceberg.

[Отчёт](report/stream-001/report.md) · [Ответы CSV](report/stream-001/answers.csv)

Результат `stream-001`: 150/150 ответов, без пропусков и дублей; финальный lag 0. Скорость 1,90 вакансии/мин с паузой. Сервис восстановился с offset 75 после остановки на 136,27 с. [Выгрузка Iceberg](report/stream-001/answers.csv).

`producer.py → vacancies → decision.py → answers → sink.py → streaming.answers`

Kafka и Python-сервисы работают в Docker, llama.cpp — на Windows. Используется SQLite-каталог ДЗ6 из соседнего репозитория `itmo-de-iceberg-pyspark`. Silver дополнена `name` и `description`; Выбраны 150 вакансий. [Метаданные источника](reference/hw6/source.json).

## Подготовка

Нужны Docker Desktop, PowerShell и GitHub CLI. Настройки — в [.env.example](.env.example). Команды выполняются из корня репозитория. Для повторного эксперимента выберите новый RUN_ID, например `$env:RUN_ID = 'stream-002'`, перед выполнением команд.

```powershell
Copy-Item .env.example .env
docker compose -f ../itmo-de-iceberg-pyspark/compose.yaml --profile s3 up -d --wait rustfs
docker compose --profile tools build tools
docker compose up -d --wait kafka
docker compose --profile tools run --rm tools -c 'from common import topics; topics()'
```

Скачать CPU-backend [llama.cpp b12977](https://github.com/ggml-org/llama.cpp/releases/tag/b12977), веса и токенизатор [T-Decision-1-2B-GGUF](https://huggingface.co/t-tech/T-Decision-1-2B-GGUF):

```powershell
New-Item -ItemType Directory -Force data/backend, data/models/tokenizer | Out-Null
gh release download b12977 --repo ggml-org/llama.cpp --pattern llama-b12977-bin-win-cpu-x64.zip --dir data/backend
Expand-Archive data/backend/llama-b12977-bin-win-cpu-x64.zip data/backend/llama-b12977
curl.exe -L --fail --retry 3 -C - -o data/models/T-Decision-1-2B-Q4_K_M.gguf https://huggingface.co/t-tech/T-Decision-1-2B-GGUF/resolve/main/T-Decision-1-2B-Q4_K_M.gguf
$tokenizerFiles = 'chat_template.jinja','config.json','new256-profile.json','preprocessor_config.json','tokenizer.json','tokenizer_config.json','video_preprocessor_config.json'
foreach ($file in $tokenizerFiles) {
    curl.exe -L --fail --retry 3 -o "data/models/tokenizer/$file" "https://huggingface.co/t-tech/T-Decision-1-2B-GGUF/resolve/main/tokenizer/$file"
    if ($LASTEXITCODE -ne 0) { throw "Download failed: $file" }
}
.\start-model.ps1
Invoke-RestMethod http://127.0.0.1:30000/health
```

SHA-256 весов: `9aa0668a77fc5fb3e047eac7276022806b6ccc060324a1575ec1ac370741ffe4`.

## Запуск

Compose и PowerShell-скрипты используют один `RUN_ID`. Проверка и CSV относятся к выбранному запуску. Если backend уже отвечает на `/health`, его можно использовать повторно. `prepare.py` дополняет Silver новым снапшотом, если нужных полей ещё нет, и проверяет сохранность прежних данных и Gold.

```powershell
docker compose --profile tools run --rm tools prepare.py
docker compose --profile tools run --rm tools -m unittest discover -s tests -v
docker compose --profile tools run --rm tools experiment.py
```

После эксперимента сохраните выбранный режим (`full` или `chunks`) в `decision-mode.json` в каталоге нового запуска. Для выполненного запуска настройка сохранена в [report/stream-001/decision-mode.json](report/stream-001/decision-mode.json). Формат:

```json
{"mode":"chunks"}
```

```powershell
.\run-stream.ps1
```

Скрипт отправляет 150 вакансий, собирает лаг, останавливает Decision Service через SIGKILL около 75-го ответа, ждёт минимум 120 секунд и запускает его с прежней группой. В конце проверяет ID, отсутствие дублей и offset восстановления, затем выгружает ответы из Iceberg. Готовая выгрузка: [report/stream-001/answers.csv](report/stream-001/answers.csv).

Транзакция Kafka связывает ответ с входным offset. Sink читает `read_committed` и делает upsert по `(run_id, vacancy_id)` перед подтверждением сообщения.

Для отдельного замера: `docker compose --profile tools run --rm tools observe.py`. Журналы и результаты выполненного запуска находятся в `report/stream-001/`.
