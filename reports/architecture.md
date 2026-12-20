# Архитектура платформы — Online Retail Data Platform

## 1. Общая информация

**Online Retail Data Platform** — проект по построению воспроизводимой платформы обработки транзакционных данных интернет-магазина на основе датасета UCI Online Retail II.

Архитектура охватывает полный цикл обработки данных:

- извлечение данных из исходного файла;
- очистку и трансформацию с помощью PySpark;
- промежуточное хранение в Parquet;
- формирование аналитического хранилища ClickHouse;
- создание аналитических витрин;
- оркестрацию процессов с помощью Apache Airflow;
- контроль качества и тестирование данных.

Основная задача платформы — обеспечить последовательную, проверяемую и воспроизводимую обработку данных от источника до аналитического слоя.

## 2. Общая архитектура

```text
                    DATA SOURCE
                 UCI Online Retail II
                    Excel (.xlsx)
                         |
                         v
                  DATA EXTRACTION
                       Python
                         |
                         v
                 DATA TRANSFORMATION
                      PySpark
                         |
          +--------------+--------------+
          |              |              |
       Cleaning     Deduplication  Classification
          |              |              |
          +--------------+--------------+
                         |
                         v
                  Feature Engineering
                         |
                         v
                    STAR SCHEMA
                         |
                         v
                   PARQUET STORAGE
                         |
                         v
                DATA QUALITY CHECKS
                         |
                         v
                  CLICKHOUSE DWH
                         |
                         v
                 ANALYTICAL MARTS
                         |
                         v
                 ANALYTICAL LAYER


                  APACHE AIRFLOW
                Pipeline Orchestration
```

Apache Airflow управляет последовательностью выполнения этапов обработки и загрузки данных.

Docker Compose обеспечивает запуск инфраструктурных компонентов проекта.

## 3. Компоненты системы

### 3.1. Источник данных

**UCI Online Retail II**

Исходные данные представлены Excel-файлом `online_retail_II.xlsx`, содержащим транзакции интернет-магазина за 2009–2011 годы.

Файл используется как исходный источник для ETL pipeline.

### 3.2. Data Extraction

**Технологии:** Python, Pandas, OpenPyXL.

На этапе извлечения:

- читаются оба листа исходного Excel-файла;
- данные разделяются на отдельные CSV-файлы;
- добавляются идентификаторы происхождения записей `source_sheet` и `source_row`.

Идентификаторы происхождения используются на последующих этапах для контроля сохранности исходных данных.

Основные модули:

- `src/extraction/excel_to_csv.py`
- `src/extraction/read_csv_spark.py`

### 3.3. Data Transformation

**Технология:** PySpark.

Обработка выполняется в несколько последовательных этапов:

1. Чтение CSV-файлов с использованием явной схемы.
2. Устранение межлистовых повторений с учётом кратности строк.
3. Очистка данных и приведение типов.
4. Классификация транзакционных записей.
5. Создание временных и аналитических признаков.
6. Формирование фактовой таблицы и измерений.

Результаты отдельных этапов сохраняются в промежуточных каталогах `data/interim/`.

Основные модули:

- `src/transformations/schema.py`
- `src/transformations/deduplication.py`
- `src/transformations/cleaning.py`
- `src/transformations/classification.py`
- `src/transformations/features.py`
- `src/transformations/dimensions.py`

### 3.4. Parquet Storage

**Технологии:** Apache Parquet, PyArrow.

После трансформаций данные сохраняются в формате Parquet.

Parquet используется как формат хранения подготовленных наборов данных перед загрузкой в DWH.

Результаты формируются в каталоге:

`data/processed/star_schema/`

Структура хранения:

- `fact_transactions`
- `dim_customers`
- `dim_products`
- `dim_country`
- `dim_date`

Такое разделение позволяет независимо проверять и загружать фактовую таблицу и измерения.

### 3.5. Data Quality

Контроль качества выполняется до загрузки данных в ClickHouse.

Основные проверки:

- количество записей;
- соответствие типов данных;
- отсутствие NULL в обязательных полях;
- уникальность ключей;
- корректность связей между фактами и измерениями;
- корректность расчёта сумм;
- согласованность классификации операций;
- сохранность идентификаторов исходных строк.

Для проверки используются модули:

- `src/quality/validate_parquet.py`
- `src/quality/validate_source_lineage.py`

Дополнительно реализована проверка идемпотентности:

`src/quality/check_idempotency.py`

### 3.6. Data Warehouse

**СУБД:** ClickHouse.

ClickHouse используется как основное аналитическое хранилище данных.

Модель хранения построена по принципу Star Schema.

В состав DWH входят:

- одна фактовая таблица `fact_transactions`;
- четыре таблицы измерений `dim_customers`, `dim_products`, `dim_country`, `dim_date`.

Таблицы используют движок MergeTree.

Связи между фактами и измерениями обеспечиваются логическими ключами и проверяются на этапе загрузки.

Загрузка выполняется из Parquet с помощью библиотеки `clickhouse-connect`.

Основные модули:

- `src/loading/clickhouse_client.py`
- `src/loading/load_star_schema.py`

SQL-структура:

`sql/clickhouse/01_create_tables.sql`

### 3.7. Analytical Data Marts

Аналитический слой реализован в ClickHouse на основе SQL-представлений (`VIEW`).

Создано девять витрин:

- `mart_daily_sales`
- `mart_monthly_sales`
- `mart_product_sales`
- `mart_customer_activity`
- `mart_customer_metrics`
- `mart_country_sales`
- `mart_cancellations`
- `mart_top_products`
- `mart_data_quality`

Витрины используют фактовую таблицу и измерения DWH.

SQL-код:

`sql/clickhouse/marts/01_sales_marts.sql`

Создание и проверка витрин выполняются модулем:

`src/loading/create_marts.py`

Подробная спецификация представлена в `reports/data_marts_specification.md`.

## 4. Оркестрация процессов

**Технология:** Apache Airflow.

Airflow отвечает за управление последовательностью выполнения ETL pipeline.

Для проекта реализован DAG:

`online_retail_pipeline`

Используется LocalExecutor.

DAG запускается вручную, автоматическое расписание не задано.

### Последовательность задач

```text
             run_etl
                |
                v
         validate_parquet
                |
                v
        validate_source_lineage
                |
                v
         load_star_schema
                |
                v
           create_marts
```
![Airflow DAG](dag.png)

| Задача | Назначение |
|---|---|
| `run_etl` | Извлечение, трансформация и сохранение данных в Parquet |
| `validate_parquet` | Проверка качества подготовленных данных |
| `validate_source_lineage` | Проверка сохранности исходных строк |
| `load_star_schema` | Загрузка фактов и измерений в ClickHouse |
| `create_marts` | Создание и проверка аналитических витрин |

Каждая задача вызывает существующий Python-модуль проекта через `BashOperator`.

Таким образом, Airflow управляет выполнением уже реализованных компонентов, не дублируя их бизнес-логику.

### Особенности выполнения

- `schedule=None` — запуск вручную.
- `catchup=False` — исторические запуски не создаются.
- `max_active_runs=1` — одновременно выполняется не более одного запуска DAG.

Полный запуск использует стратегию обновления данных `full refresh`.

## 5. Инфраструктура

Инфраструктура запускается с помощью Docker Compose.

Основные сервисы:

| Сервис | Назначение |
|---|---|
| PostgreSQL | Вспомогательная реляционная база данных проекта |
| ClickHouse | Основное аналитическое хранилище |
| Airflow API Server | Веб-интерфейс и API Airflow |
| Airflow Scheduler | Планирование и запуск задач |
| Airflow DAG Processor | Обнаружение и обработка DAG-файлов |
| Airflow PostgreSQL | Хранение метаданных Airflow |
| Airflow Init | Первоначальная инициализация Airflow |

Для Airflow используется LocalExecutor и отдельная база PostgreSQL для метаданных.

Таким образом, в инфраструктуре используются два независимых экземпляра PostgreSQL:

- PostgreSQL проекта;
- PostgreSQL для метаданных Airflow.

### Основные порты

| Сервис | Порт хоста |
|---|---:|
| PostgreSQL проекта | 5434 |
| ClickHouse HTTP | 8123 |
| ClickHouse Native | 9005 |
| Airflow UI | 8080 |

## 6. Организация хранения данных

Данные разделены по этапам обработки.

| Уровень | Каталог | Содержание |
|---|---|---|
| Raw | `data/raw/` | Исходный Excel-файл |
| Interim | `data/interim/` | Промежуточные результаты ETL |
| Processed | `data/processed/` | Подготовленные таблицы Star Schema |
| DWH | ClickHouse | Факты и измерения |
| Analytical | ClickHouse | Аналитические представления |

Такое разделение позволяет отслеживать движение данных и проверять результаты отдельных этапов обработки.

## 7. Основные архитектурные решения

| Решение | Обоснование |
|---|---|
| PySpark для трансформаций | Обработка большого объёма табличных данных и построение распределённого ETL |
| Parquet для промежуточного хранения | Колончатый формат, подходящий для аналитических нагрузок |
| Star Schema для DWH | Разделение фактов и измерений, удобное для аналитических запросов |
| ClickHouse для DWH | Аналитическая СУБД для выполнения OLAP-запросов |
| Airflow для оркестрации | Управление зависимостями и последовательностью выполнения задач |
| Docker Compose для инфраструктуры | Воспроизводимый запуск сервисов |
| Pytest для тестирования | Автоматическая проверка трансформаций, качества и интеграции |

## 8. Ограничения текущей архитектуры

- Используется полная перезагрузка данных, а не инкрементальная загрузка.
- При загрузке Star Schema таблицы ClickHouse очищаются перед повторной загрузкой.
- Аналитические витрины реализованы как обычные SQL Views, а не материализованные представления.
- SCD и историческое версионирование измерений не реализованы.
- Физические ограничения внешних ключей в ClickHouse не используются; корректность связей проверяется программно.
- Airflow запускает pipeline вручную, без автоматического расписания.

## 9. Связанные документы

- `reports/data_profiling.md` — исследование исходных данных.
- `reports/data_model.md` — структура аналитического хранилища.
- `reports/data_marts_specification.md` — спецификация аналитических витрин.
- `reports/data_quality_report.md` — контроль качества и результаты тестирования.

## 10. Основные точки входа в код

| Назначение | Файл |
|---|---|
| Запуск ETL | `src/main.py` |
| Создание SparkSession | `src/utils/spark_session.py` |
| Загрузка Star Schema | `src/loading/load_star_schema.py` |
| Создание витрин | `src/loading/create_marts.py` |
| Проверка Parquet | `src/quality/validate_parquet.py` |
| Проверка происхождения данных | `src/quality/validate_source_lineage.py` |
| Airflow DAG | `airflow/dags/online_retail_pipeline.py` |
| Docker-инфраструктура | `docker-compose.yml` |