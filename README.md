# Async Docx to Markdown Converter API (Вариант 2)

Асинхронный HTTP API-сервис на базе `ThreadingHTTPServer` для конвертации документов `.docx` в формат Markdown с фоновой обработкой очереди задач, доставкой уведомлений в реальном времени по протоколу **Server-Sent Events (SSE)** и хранением данных в **SQLite (PonyORM)**.

## Архитектура и возможности

- **Асинхронная постановка задач:** `PUT /rest/api/v1.0/instruction/submit/:uid` сохраняет инструкцию в БД и сразу возвращает ответ клиенту без блокирующего ожидания конвертации.
- **Фоновый обработчик (`BackgroundWorker`):** периодически опрашивает таблицу `Instruction` (`created > last_update`), запускает конвертацию `.docx -> .md`, сохраняет результат в `Response` (`done` или `error`) и отправляет событие в брокер.
- **Потоковые уведомления (SSE):** `GET /rest/api/v1.0/events` поддерживает соединение `text/event-stream` с периодическими `: keepalive` и рассылкой событий через потокобезопасный `EventBroker`.
- **Асинхронный клиент (`AsyncSseClient`):** отправляет пакет инструкций и асинхронно ожидает завершения всех задач через поток SSE-событий.
- **Тестирование и качество кода:** model-based тесты (`Hypothesis`), интеграционные тесты SSE/HTTP, **100% покрытие ветвей (`coverage --branch`)** и проверка стиля (`flake8`).

## Структура проекта

```text
practica3/
├── config.json                 # Конфигурация хоста, порта, БД и интервала опроса
├── Makefile                    # Команды установки, линтинга, тестов и запуска
├── requirements.txt            # Зависимости проекта
├── test_samples/               # Тестовые входные .docx файлы (sample1..4.docx)
├── src/
│   ├── async_client.py         # Асинхронный HTTP/SSE-клиент (AsyncSseClient)
│   ├── cli.py                  # CLI-утилита конвертации одиночного .docx файла
│   ├── client.py               # Синхронный REST API клиент (ApiClient)
│   ├── config.py               # Загрузка параметров из config.json
│   ├── constants.py            # HTTP-статусы, заголовки, медиатипы и константы
│   ├── converter.py            # Логика преобразования .docx в Markdown
│   ├── events.py               # Потокобезопасный pub/sub брокер событий (EventBroker)
│   ├── server.py               # Многопоточный HTTP/SSE сервер (ApiRequestHandler)
│   ├── worker.py               # Фоновый планировщик обработки инструкций
│   └── storage/
│       ├── base.py             # Абстрактный интерфейс хранилища
│       └── orm_storage.py      # Реализация хранилища на PonyORM (SQLite)
└── tests/
    ├── demo_stage1.py          # Демонстрация Этапа 1 (асинхронный фоновый воркер)
    ├── demo_stage2.py          # Демонстрация Этапа 2 (пакетная отправка + SSE)
    ├── make_fixtures.py        # Генератор тестовых .docx документов
    ├── test_async_sse.py       # Интеграционные и модульные тесты SSE, HTTP и CLI
    ├── test_cli.py             # Тесты CLI-конвертера
    └── test_mbt_orm.py         # Model-Based тесты (Hypothesis) для REST + Worker + ORM
