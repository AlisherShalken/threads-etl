\# Threads Full Reload ETL (ClickHouse + Airflow)



Тестовое задание: парсинг публикаций Threads по ключевым словам с загрузкой в ClickHouse

и оркестрацией через Airflow.



---



\## 🎯 Цель



Регулярно собирать публикации Threads по ключевым словам (например: `magnumgo`)

из \*\*JSON API\*\*, загружать данные в \*\*ClickHouse\*\* и парсить необходимые поля

исключительно на стороне ClickHouse.



---



\## ⚠️ Важно про источник данных (Threads API)



На текущий момент \*\*Threads не предоставляет публичный Search API\*\*

для получения постов по ключевым словам.



В рамках тестового задания:

\- источник данных \*\*замокан JSON-ответом\*\*

\- архитектура пайплайна полностью соответствует требованиям

\- источник легко заменяется на любой реальный JSON API без изменения логики ETL



HTML / DOM / скрейпинг \*\*не используется\*\*.



---



\## 🏗 Архитектура



\### 1️⃣ Raw слой (staging)



Таблица: `stg\_threads.threads\_posts\_raw`



| Поле | Тип |

|---|---|

| keyword | String |

| source\_post\_id | String |

| raw\_json | String |

| fetched\_at | DateTime |

| load\_date | Date |



Особенности:

\- Только \*\*FULL RELOAD\*\*

\- Перед каждой загрузкой выполняется `TRUNCATE`

\- Хранится \*\*полный JSON без изменений\*\*

\- Парсинг на этом шаге отсутствует



---



\### 2️⃣ Parsed слой (data mart)



View: `dm\_threads.threads\_posts`



Парсинг выполняется \*\*исключительно средствами ClickHouse\*\*:



\- `JSONExtractString`

\- `parseDateTimeBestEffort`



Поля:

\- keyword

\- username — автор поста

\- post\_url — ссылка на пост

\- post\_text — текст поста

\- post\_created\_at — дата и время публикации

\- ingested\_at — время загрузки

\- source\_post\_id

\- load\_date



---



\### 3️⃣ Дедупликация



Уникальность:

\- `source\_post\_id`

\- при необходимости дополняется `keyword`



Решение:

\- реализуется на стороне ClickHouse

\- возможно расширение до `ReplacingMergeTree` или `DISTINCT`



---



\## 🔁 Принцип загрузки



\- Используется \*\*только FULL RELOAD\*\*

\- Инкрементальные загрузки, курсоры и watermark \*\*не применяются\*\*

\- Каждый запуск — полный пересбор данных за доступный период



---



\## ⏱ Airflow



DAG: `threads\_full\_reload`



Шаги:

1\. `truncate\_raw\_tables`

2\. `fetch\_posts\_from\_api`

3\. `parse\_raw\_to\_dm`

4\. `dq\_checks`



Периодичность:

\- `@daily`



Retries:

\- 3 попытки



---



\## ✅ Контроль качества (DQ)



Реализованы следующие проверки:

\- `username IS NOT NULL`

\- `post\_url IS NOT NULL`

\- `post\_created\_at` успешно парсится

\- `count(\*) > 0`



---



\## 🚀 Запуск



\### Python ingestion (ручной запуск)



```bash

python fetch\_threads.py



