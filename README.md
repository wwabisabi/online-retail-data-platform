# Online Retail Data Platform

**End-to-end Data Engineering проект** на основе датасета UCI Online Retail II.

Проект представляет собой воспроизводимый ETL pipeline для обработки транзакционных данных интернет-магазина, построения аналитического хранилища и подготовки данных для аналитики.

## Архитектура

    UCI Online Retail II (Excel)
                |
                v
         Python Extraction
                |
                v
           PySpark ETL
                |
                v
           Parquet Storage
                |
                v
         ClickHouse DWH
           (Star Schema)
                |
                v
        Analytical Marts

**Apache Airflow** оркестрирует выполнение pipeline, Docker обеспечивает контейнеризированную инфраструктуру.

## Технологический стек

- **Языки:** Python, SQL
- **Обработка данных:** PySpark, Pandas, PyArrow
- **Хранилище:** Parquet
- **DWH:** ClickHouse
- **Оркестрация:** Apache Airflow
- **Инфраструктура:** Docker, Docker Compose
- **Тестирование:** Pytest

## Ключевые результаты

| Метрика | Значение |
|---|---:|
| Обработано строк транзакций | 1,044,848 |
| Клиентов | 5,942 |
| Товаров | 5,304 |
| Стран | 43 |
| Таблиц измерений | 4 |
| Таблиц фактов | 1 |
| Аналитических представлений | 9 |
| Автоматических тестов | 43 passed |

## Что реализовано

- Извлечение и обработка исходных данных из Excel.
- Дедупликация, очистка данных и классификация транзакций.
- Feature engineering с помощью PySpark.
- Хранилище данных по схеме «звезда» (Star Schema) в ClickHouse.
- Промежуточное хранение в формате Parquet.
- Девять аналитических витрин данных.
- DAG в Airflow для оркестрации pipeline.
- Проверки качества данных и автоматические тесты.

## Структура проекта

    ├── airflow/       # Оркестрация pipeline
    ├── data/          # Сырые, промежуточные и обработанные данные
    ├── notebooks/     # Разведочный анализ данных (EDA)
    ├── reports/       # Техническая документация и отчёты
    ├── scripts/       # Скрипты аудита
    ├── sql/           # Схема DWH и аналитические витрины
    ├── src/           # Модули ETL и контроля качества данных
    └── tests/         # Автоматические тесты

## Документация

Подробная документация находится в [`reports/`](reports/):

- [Data Profiling](reports/data_profiling.md) — исследование исходных данных.
- [Data Marts Specification](reports/data_marts_specification.md) — описание аналитических витрин.
- [Architecture](reports/architecture.md) — архитектура платформы.
- [Data Model](reports/data_model.md) — структура Star Schema.
- [ETL Pipeline](reports/etl_pipeline.md) — этапы и правила обработки данных.
- [Data Quality Report](reports/data_quality_report.md) — проверки качества и результаты тестирования.

## Запуск проекта

Требования: Python 3.12, Docker и Docker Compose.

    git clone https://github.com/wwabisabi/online-retail-data-platform.git
    cd online-retail-data-platform

    cp .env.example .env
    # Настроить переменные окружения

    docker compose up -d --build

После запуска инфраструктуры pipeline выполняется вручную через Airflow UI: `http://localhost:8080`.

## Источник данных

[UCI Online Retail II](https://archive.ics.uci.edu/dataset/502/online+retail+ii) — транзакционные данные интернет-магазина за 2009–2011 годы.

Лицензия: CC BY 4.0.