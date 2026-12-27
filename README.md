# Инструкция по запуску

### 1. Подготовка

# Coffee Pod Capsule Prices Data Pipeline

Стенд для потоковой загрузки, валидации и анализа данных о ценах на кофейные капсулы в регионах США с использованием Apache Kafka, Apache Airflow и ClickHouse.

👉🏻 [Подробное описание проекта и отчёт по ЛР8](docs/Итоговый_проект_ЛР8.pdf)

Датасет: [coffee-pod-capsule-prices-raw-dataset-2026](https://huggingface.co/datasets/costinflation/coffee-pod-capsule-prices-raw-dataset-2026)

## Запуск стенда

### 1. Клонируйте репозиторий или скачайте zip-архив вручную

```bash
git clone https://github.com/<ВАШ_ЛОГИН>/coffee-pod-data-pipeline.git
cd coffee-pod-data-pipeline


2. Настройка окружения
В файле .env замените IP-адрес виртуальной машины на свой. Проверить его можно командой:

bash
ip a
(Если файла .env ещё нет, скопируйте его из .env.example.)

Датасет лежит в репозитории в папке data/ (или producer/) в сжатом виде — например, data/coffee_pods.csv.gz. Генератор читает его автоматически. При желании можно распаковать:

bash
gunzip -c data/coffee_pods.csv.gz > data/coffee_pods.csv
3. Запуск контейнеров
Из корня проекта выполните:

bash
docker compose --env-file .env \
  -f docker-compose-clickhouse-airflow-kafka-final.yaml up -d --build
Проверить состояние контейнеров:

bash
docker compose --env-file .env \
  -f docker-compose-clickhouse-airflow-kafka-final.yaml ps
Убедитесь, что среди запущенных сервисов есть airflow-triggerer — без него задачи с deferrable=True зависнут в статусе deferred.

4. Инициализация ClickHouse
Из корня проекта выполните команду, которая запустит скрипт инициализации баз данных, таблиц, представлений, индексов, проекций и витрин:

bash
docker compose --env-file .env \
  -f docker-compose-clickhouse-airflow-kafka-final.yaml \
  exec -T clickhouse-single-node \
  clickhouse-client --multiquery < sql/init_clickhouse.sql
(Если DDL разбит на несколько файлов в sql/, выполните их по порядку:)

bash
for f in sql/01_databases.sql \
         sql/02_staging_tables.sql \
         sql/03_staging_views.sql \
         sql/04_storage_clean.sql \
         sql/05_marts.sql; do
  docker compose --env-file .env \
    -f docker-compose-clickhouse-airflow-kafka-final.yaml \
    exec -T clickhouse-single-node \
    clickhouse-client --multiquery < "$f"
done
5. Создание топика в Kafka
bash
docker exec kafka-kraft-single \
  /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --create \
  --if-not-exists \
  --topic coffee_pod_capsule_stream \
  --partitions 3 \
  --replication-factor 1
Проверить, что топик создан с 3 партициями:

bash
docker exec kafka-kraft-single \
  /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --describe \
  --topic coffee_pod_capsule_stream
6. Настройка Airflow
Перейдите по адресу: http://<ВАШ_IP>:8080

login: airflow

password: airflow

Создайте два подключения во вкладке Admin → Connections:

ClickHouse (click_test):

Connection Id: click_test

Connection Type: ClickHouse

Host: <ВАШ_IP>

Port: 8123

Login: admin

Password: admin

Schema: default

Apache Kafka (kafka_default), тип Apache Kafka, поле Config Dict:

json
{
  "bootstrap.servers": "kafka:9092",
  "group.id": "airflow_kafka_watcher_group",
  "security.protocol": "PLAINTEXT",
  "auto.offset.reset": "earliest"
}
Включите (снимите с паузы) оба DAG-а:

coffee_incremental_etl_dag

coffee_kafka_watcher_dag

7. Отправка данных в Kafka
Запустите генератор из корня проекта:

bash
python3 producer/stream_generator.py
Генератор читает датасет data/coffee_pods.csv (или .csv.gz) и отправляет сообщения в топик coffee_pod_capsule_stream в формате JSONEachRow. Каждое 25-е сообщение — синтаксически битый JSON, каждое 10-е (кроме кратных 25) — бизнес-ошибка (невалидная дата, неположительная цена, пустые обязательные поля и т.п.).

Для демонстрационного или массового прогона можно указать количество строк и паузу между сообщениями в секундах:

bash
# небольшой поток: 60 сообщений с паузой 0.1 с
python3 producer/stream_generator.py 60 0.1

# массовая загрузка: 50 000 сообщений без паузы
python3 producer/stream_generator.py 50000 0
8. Остановка стенда
bash
docker compose --env-file .env \
  -f docker-compose-clickhouse-airflow-kafka-final.yaml down
Проверка результата
В DBeaver или через clickhouse-client:

sql
-- Баланс по трём слоям: raw = clean + errors
SELECT 'raw' AS layer, count() AS rows_cnt FROM staging.coffee_raw
UNION ALL
SELECT 'clean', count() FROM storage.coffee_clean
UNION ALL
SELECT 'errors', count() FROM staging.coffee_errors;
Должен выполняться баланс raw = clean + errors (например, 50 200 = 44 176 + 6 024).

Распределение ошибок по причинам:

sql
SELECT error_reason, count() AS cnt
FROM staging.coffee_errors
GROUP BY error_reason
ORDER BY cnt DESC;
Проверка аналитической витрины через -Merge:

sql
SELECT observed_date, geography_label, product_name,
       countMerge(observations) AS events,
       round(avgMerge(average_price), 2) AS avg_price
FROM data_marts.coffee_price_region_day
GROUP BY observed_date, geography_label, product_name
ORDER BY observed_date DESC
LIMIT 10;
