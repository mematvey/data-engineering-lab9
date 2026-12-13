# data-engineering-lab9

Домашнее задание 9 по инженерии данных, вариант 9 (разработчик на мобильных платформах)

Отправитель берёт 200 вакансий из silver ДЗ 6 и передаёт их через Kafka. Сервис определяет грейд и формат работы с помощью регулярных выражений, приёмник сохраняет ответы в Iceberg

Отчёт лежит в `docs/report.pdf`, выводы команд в `outputs`, выборка и результаты в `results`, схемы сообщений в `schemas`

Нужны Docker Desktop, uv, RustFS с бакетом `hw8-lake` и каталог SQLite с таблицами `bronze.vacancies` и `silver.vacancies`. Скопируйте `.env.example` в `.env`, укажите ключи RustFS и путь к каталогу

```powershell
docker start rustfs-hw3
docker compose -p hw9 up -d --wait
uv sync
uv run python src\setup_kafka.py
uv run python src\setup_iceberg.py
uv run python src\select_batch.py
```

Для запуска нужны пустые топики и пустая таблица ответов. Команды `setup_kafka.py --reset` и `setup_iceberg.py --reset` удаляют прежние результаты на выбранном стенде

Удалите файлы прогресса прошлого запуска и запустите приёмник, монитор, сервис и отправитель в отдельных окнах, в этом порядке

```powershell
Remove-Item outputs\decision_progress.csv, outputs\sink_progress.csv -ErrorAction SilentlyContinue
uv run python src\sink.py --expected 200
uv run python src\monitor.py --expected 200
uv run python -u src\decision.py --run 1 --sleep 1.5
uv run python src\producer.py
```

Чтобы проверить перезапуск, остановите сервис после сотой строки данных в `outputs/decision_progress.csv`. Через 120 секунд запустите его снова

```powershell
uv run python -u src\decision.py --run 2 --sleep 1.5 --limit 100
```

Когда приёмник и монитор закончат работу, выгрузите ответы и проверьте результаты

```powershell
uv run python src\export.py
uv run python src\validate.py
uv run python src\summary.py
```

Проверить правила и обработку ошибки записи можно так

```powershell
$env:PYTHONPATH = "src"
uv run python -m unittest discover -s tests -v
```
