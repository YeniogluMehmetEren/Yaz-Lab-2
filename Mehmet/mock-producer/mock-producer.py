import json
import os
import random
import time
from datetime import datetime, timezone
from kafka import KafkaProducer
from dotenv import load_dotenv

load_dotenv(dotenv_path="../.env")

TOPIC_NAME = os.getenv("KAFKA_RAW_TOPIC", "traffic.raw")

producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)

junctions = ["kavsak_1", "kavsak_2", "kavsak_3"]

print(f"Kafka'ya veri gonderimi basladi -> Topic: {TOPIC_NAME}")
print("Durdurmak icin Ctrl+C yapabilirsin.\n")

try:
    while True:
        for junction_id in junctions:
            data = {
                "timestamp": datetime.now(timezone.utc).isoformat(),
                "junction_id": junction_id,
                "queue_length": random.randint(0, 20),       # kuyruktaki arac sayisi
                "avg_speed": round(random.uniform(5.0, 50.0), 2),  # ortalama hiz (km/h)
                "waiting_time": round(random.uniform(0.0, 60.0), 2) # bekleme suresi (sn)
            }
            producer.send(TOPIC_NAME, value=data)
            print("Gonderildi:", data)
        
        producer.flush()
        time.sleep(2)

except KeyboardInterrupt:
    print("\nDurduruldu.")
finally:
    producer.close()
