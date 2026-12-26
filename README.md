# Построение сквозного событийно-управляемого конвейера данных (Event-Driven End-to-End Data Pipeline) на базе Apache Kafka, ClickHouse и Apache Airflow

## Датасет, используемый в работе
* https://huggingface.co/datasets/keeprich/oanda-trading-data

## Структура репозитория
* `clickhouse-airflow-kafka-final/` - конфигурация Docker Compose, Airflow, DAG-и (`oanda_kafka_watcher_dag.py`, `oanda_incremental_etl_dag.py`), коллбэки (`oanda_kafka_callbacks.py`), генератор (`stream_generator.py`).
* `sql/` - скрипты инициализации слоёв `staging`, `storage` и `data_marts` в ClickHouse.
* `dataset/` - скрипт подготовки датасета (`merge_dataset.py`).
* `docs/` - отчёт по работе.

## Инструкция по развёртыванию
### 1. Подготовка датасета
В папке `dataset/` уже лежат исходные 6 файлов датасета и 1 объединённый файл `oanda_dataset.csv` (именно `oanda_dataset.csv` используется в работе).

*Примечание: С помощью файла `dataset/merge_dataset.py` можно самостоятельно объединить 6 csv-файлов в 1 файл `oanda_dataset.csv`.* 

### 2. Подготовка директорий
```bash
git clone https://github.com/vendin0505/Big-Data.git /test_run
cd /test_run/clickhouse-airflow-kafka-final
chmod -R 777 airflow/logs
```

Не забудьте скопировать подготовленный на 1 шаге датасет `oanda_dataset.csv` в папку стенда `/test_run/clickhouse-airflow-kafka-final/`.

В yaml-файлах в секциях ports используется ip `"192.168.56.101"`, ip-адрес вашей VM может отличаться. При необходимости укажите ip-адрес вашей VM.

### 3. Запуск Docker
```bash
docker compose -f docker-compose-clickhouse-airflow-kafka-final.yaml up airflow-init
docker compose -f docker-compose-clickhouse-airflow-kafka-final.yaml up -d
```

### 4. Создание топика в Apache Kafka
```bash
docker exec -it kafka-kraft-single /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka:9092 \
  --create \
  --topic oanda_stream \
  --partitions 3 \
  --replication-factor 1
```

### 5. Инициализация баз данных в ClickHouse
Подключитесь к ClickHouse и выполните скрипт `sql/init_staging_storage_datamarts.sql`.

### 6. Настройка подключений и запуск DAG в Airflow
Настройте подключения в Airflow (`clickhouse_default` (логин/пароль: admin/admin), `kafka_default`), включите 2 DAG-а (`oanda_incremental_etl_dag`, `oanda_kafka_watcher_dag`).

### 7. Запуск генератора
```bash
python3 stream_generator.py
```
