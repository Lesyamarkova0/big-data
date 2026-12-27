# Инструкция по запуску

[Отчет по лабораторной работе 8](Лабораторная_работа_8.pdf)

Датасет: [coffee-pod-capsule-prices-raw-dataset-2026](https://huggingface.co/datasets/costinflation/coffee-pod-capsule-prices-raw-dataset-2026)


## 1. Скачивание проекта

На странице репозитория нажмите **Code → Download ZIP** и распакуйте архив.  
После распаковки перейдите в папку проекта:

```bash
cd big-data
```

Узнайте IP-адрес вашей виртуальной машины командой:

```
ip a
```

Замените старый IP-адрес (вида 192.168.56.*) на ваш актуальный IP в файле docker-compose-clickhouse-airflow-kafka-final.yaml

## 2. Запуск контейнеров
Из корня проекта выполните:

```
sudo docker compose -f docker-compose-clickhouse-airflow-kafka-final.yaml up -d
```

Проверьте состояние контейнеров:

```bash
sudo docker compose -f docker-compose-clickhouse-airflow-kafka-final.yaml ps
```

## 3. Инициализация ClickHouse
Из корня проекта выполните скрипт create_databases.sql. Он создаёт базы staging, storage, data_marts, все таблицы, представления, индексы, проекции и витрины:

```bash
sudo docker compose -f docker-compose-clickhouse-airflow-kafka-final.yaml \
  exec -T clickhouse-single-node \
  clickhouse-client --multiquery < create_databases.sql
```

## 4. Создание топика в Kafka
```bash
docker exec -it kafka-kraft-single /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka:9092 \
  --create \
  --topic coffee_pod_capsule_stream \
  --partitions 3 \
  --replication-factor 1
```

Проверить, что топик создан с 3 партициями:

```bash
docker exec -it kafka-kraft-single /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka:9092 \
  --describe \
  --topic coffee_pod_capsule_stream
```
  
## 5. Настройка соединений в Airflow
Перейдите по адресу: http://<ваш_IP>:8080

- **login:** `airflow`
- **password:** `airflow`

Создайте два подключения во вкладке Admin → Connections:

**ClickHouse**
```
Connection Id: click_test
Connection Type: ClickHouse
Host: <ваш_IP>
Port: 8123
Login: admin
Password: admin
```

**Apache Kafka**
```
Connection Id: kafka_default 
Connection Type: Apache Kafka
```

Config Dict:
```json
{
  "bootstrap.servers": "kafka:9092",
  "group.id": "airflow_kafka_watcher_group",
  "security.protocol": "PLAINTEXT",
  "auto.offset.reset": "earliest"
}
```

Включите оба DAG-а:

- **coffee_incremental_etl_dag**
- **coffee_kafka_watcher_dag**

## 6. Отправка данных в Kafka

Запустите генератор из корня проекта:

```bash
python3 stream_generator.py
```

## 7. Остановка стенда
```bash
sudo docker compose -f docker-compose-clickhouse-airflow-kafka-final.yaml down
```

## Проверка результата
В DBeaver или через clickhouse-client выполните:

Баланс по трём слоям: raw = clean + errors

```sql
SELECT 'raw' AS layer, count() AS cnt FROM staging.coffee_raw
UNION ALL SELECT 'valid', count() FROM storage.coffee_clean
UNION ALL SELECT 'errors', count() FROM staging.coffee_errors;
```

Распределение ошибок по причинам:

```sql
SELECT error_reason, count() AS cnt FROM staging.coffee_errors
GROUP BY error_reason ORDER BY cnt DESC;
```

Проверка аналитической витрины через -Merge:

```sql
SELECT observed_date, geography_label, product_name,
    countMerge(observations) AS events,
    round(avgMerge(average_price),2) AS avg_price
FROM data_marts.coffee_price_region_day
GROUP BY observed_date, geography_label, product_name
ORDER BY observed_date DESC LIMIT 10;
```
