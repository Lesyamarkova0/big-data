#!/usr/bin/env python3

import csv
import gzip
import os
import json
import subprocess
import time
import sys
from itertools import cycle

# Configuration
CSV_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), "data", "coffee_pods.csv.gz")
TOPIC = "coffee_pod_capsule_stream"
CONTAINER = "kafka-kraft-single"

BATCH_SIZE = 100
BATCH_DELAY = 0.1

BUSINESS_ERROR_INTERVAL = 10
BROKEN_JSON_INTERVAL = 25

cmd = [
    "docker", "exec", "-i", CONTAINER,
    "/opt/kafka/bin/kafka-console-producer.sh",
    "--bootstrap-server", "kafka:9092",
    "--topic", TOPIC,
    "--producer-property",
    "partitioner.class=org.apache.kafka.clients.producer.RoundRobinPartitioner"
]

columns = [
    "series_id", "series_title", "canonical_url", "geography_type",
    "geography_id", "geography_label", "observed_date", "product_name",
    "quantity_value", "quantity_unit", "quantity_name",
    "price_amount", "currency_code",
    "normalized_price_amount", "normalized_quantity_value", "normalized_quantity_unit"
]

# Global counters
i = 1
batch_number = 0

valid_count = 0
business_error_count = 0
broken_json_count = 0

batch = []

try:
    opener = gzip.open if CSV_PATH.endswith(".gz") else open
    with opener(CSV_PATH, "rt", encoding="utf-8-sig", newline="") as file:
        reader = csv.DictReader(file)
        rows = list(reader)
        
        proc = subprocess.Popen(
            cmd,
            stdin=subprocess.PIPE,
            text=True,
            encoding="utf-8"
        )

        print("Генератор запущен.")
        print(f"Размер пачки: {BATCH_SIZE}")
        print(f"Пауза: {BATCH_DELAY} сек.")
        print("Для остановки нажмите Ctrl+C.\n")

        try:
            for row in cycle(rows):
                # Inject malformed JSON
                if i % BROKEN_JSON_INTERVAL == 0:
                    line = '{"broken_json_payload": 12345'
                    tag = "BROKEN_JSON"
                    broken_json_count += 1

                # Inject business errors
                elif i % BUSINESS_ERROR_INTERVAL == 0:
                    msg = {col: row[col] for col in columns}
                    error_type = i % 4
                    
                    if error_type == 0:
                        msg["price_amount"] = f"-{float(row['price_amount']):.2f}"
                        tag = "NEGATIVE_PRICE"
                    elif error_type == 1:
                        msg["product_name"] = ""
                        tag = "EMPTY_PRODUCT"
                    elif error_type == 2:
                        msg["observed_date"] = "not-a-date"
                        tag = "INVALID_DATE"
                    else:
                        msg["geography_id"] = ""
                        tag = "EMPTY_GEO"
                    
                    line = json.dumps(msg, ensure_ascii=False)
                    business_error_count += 1

                # Send valid dataset records
                else:
                    msg = {col: row[col] for col in columns}
                    line = json.dumps(msg, ensure_ascii=False)
                    tag = "VALID"
                    valid_count += 1

                batch.append(line)
                i += 1

                # Send a batch
                if len(batch) >= BATCH_SIZE:
                    batch_number += 1
                    proc.stdin.write("\n".join(batch) + "\n")
                    proc.stdin.flush()

                    print(f"[Batch #{batch_number}] VALID: {valid_count}, "
                          f"Business errors: {business_error_count}, "
                          f"Broken JSON: {broken_json_count}")

                    batch.clear()
                    time.sleep(BATCH_DELAY)

        finally:
            if batch:
                proc.stdin.write("\n".join(batch) + "\n")
                proc.stdin.flush()
                batch.clear()
            proc.stdin.close()
            proc.wait()

except KeyboardInterrupt:
    print("\nОстановка генератора...")

except FileNotFoundError:
    print(f"Ошибка: файл {CSV_PATH} не найден.")
    sys.exit(1)

print(f"\nОбработано строк: {i - 1}")
print(f"VALID: {valid_count}")
print(f"Business errors: {business_error_count}")
print(f"BROKEN_JSON: {broken_json_count}")
