# Online Retail Data Platform

End-to-end Data Engineering project на основе датасета UCI Online Retail II.

## О проекте

Цель проекта — разработать платформу обработки и аналитики транзакционных данных интернет-магазина.

Проект охватывает полный цикл работы с данными:

- исследование и подготовка исходных данных;
- ETL с использованием PySpark;
- построение аналитического хранилища данных (DWH);
- создание аналитических витрин в ClickHouse;
- оркестрация процессов с помощью Apache Airflow;
- контроль качества данных и тестирование.

## Технологический стек

- Python
- PySpark / Apache Spark
- PostgreSQL
- ClickHouse
- Apache Airflow
- Docker / Docker Compose
- Parquet
- Pandas / Polars
- Pytest
- Git / GitHub

## Источник данных

**Online Retail II**

UCI Machine Learning Repository:

https://archive.ics.uci.edu/dataset/502/online+retail+ii

Исходный датасет содержит транзакции интернет-магазина за период с декабря 2009 года по декабрь 2011 года.

Формат исходного файла: Excel (`online_retail_II.xlsx`).

Лицензия: CC BY 4.0.

## Архитектура проекта

Планируемый поток обработки данных:

Excel → Python → PySpark ETL → Parquet → ClickHouse DWH → Аналитические витрины

PostgreSQL используется как вспомогательная реляционная база данных.

Apache Airflow будет отвечать за оркестрацию ETL-процессов.

## Структура проекта

```text
online-retail-data-platform/
│
├── data/
│   ├── raw/          # Исходные данные
│   ├── interim/      # Промежуточные данные
│   └── processed/    # Обработанные данные
│
├── notebooks/        # Исследование и анализ данных
├── reports/          # Отчёты и результаты анализа
├── src/              # Исходный код ETL
├── tests/            # Тесты
├── configs/          # Конфигурационные файлы
├── docker/           # Дополнительные Docker-файлы
├── logs/             # Логи
│
├── docker-compose.yml
├── requirements.txt
├── .env.example
├── .gitignore
└── README.md
```


## Локальный запуск

### 1. Клонирование репозитория

```bash
git clone https://github.com/wwabisabi/online-retail-data-platform.git
cd online-retail-data-platform
```

### 2. Настройка Python-окружения

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
```

### 3. Настройка переменных окружения

```bash
cp .env.example .env
```

Заполнить `.env` собственными паролями.

### 4. Запуск баз данных

```bash
docker compose up -d
```

### 5. Проверка контейнеров

```bash
docker compose ps
```

### Порты сервисов

| Сервис | Адрес |
|---|---|
| PostgreSQL | `localhost:5434` |
| ClickHouse HTTP | `localhost:8123` |
| ClickHouse Native | `localhost:9005` |

## Текущий статус проекта

- [x] Исследование исходного датасета
- [x] Аудит качества данных
- [x] Подготовка структуры проекта
- [x] Настройка Python-окружения
- [x] Настройка Git и GitHub
- [x] Настройка Docker Compose
- [x] Запуск и проверка PostgreSQL
- [x] Запуск и проверка ClickHouse
- [ ] Разработка PySpark ETL
- [ ] Построение DWH
- [ ] Создание аналитических витрин
- [ ] Настройка Apache Airflow
- [ ] Тестирование качества данных

## Документация

- `reports/data_profiling.md` — результаты исследования и аудита исходных данных.