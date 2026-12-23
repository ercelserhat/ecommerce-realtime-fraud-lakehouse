import json
import logging
import os
import random
import time
from datetime import datetime, timedelta
from kafka import KafkaProducer
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError

logging.basicConfig(
    level = logging.INFO,
    format = "%(asctime)s | %(levelname)s | %(message)s",
)

BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
TOPIC_NAME = os.getenv("KAFKA_TOPIC", "ecommerce.events.v1")
BRONZE_BASE_DIR = "/data_lake/bronze"

def fmt_ts(dt: datetime) -> str:
    return dt.strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]

def ensure_topic(num_partitions: int = 3):
    admin = KafkaAdminClient(bootstrap_servers = BOOTSTRAP_SERVERS, client_id = "ecom_admin")
    try: 
        existing = admin.list_topics()
        if TOPIC_NAME in existing:
            logging.info(f"Topic zaten mevcut: '{TOPIC_NAME}'")
            return
        topic = NewTopic(name=TOPIC_NAME, num_partitions=num_partitions, replication_factor=1)
        admin.create_topics(new_topics=[topic], validate_only=False)
        logging.info(f"Yeni Topic oluşturuldu -> '{TOPIC_NAME}' ({num_partitions} Partition)")
    except TopicAlreadyExistsError:
        logging.info(f"Topic zaten mevcut: '{TOPIC_NAME}'")
    finally:
        admin.close()

def create_producer() -> KafkaProducer:
    return KafkaProducer(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        client_id="ecom_simulator",
        acks="all",
        key_serializer=lambda k: k.encode("utf-8"),
        value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
    )

def emit_event(producer: KafkaProducer, bronze_file, event: dict) -> None:
    # Canlı Hat (Kafka): Aynı user_id hep aynı Partition'a düşsün diye key=user_id
    producer.send(TOPIC_NAME, key=event["user_id"], value=event)

    # Yığın Hattı (Bronze Data Lake): Dosyaya tek satır JSON (.jsonl) olarak yazıyoruz. 
    bronze_file.write(json.dumps(event, ensure_ascii=False) + "\n")

def run_simulation() -> None: 
    ensure_topic(3)
    producer = create_producer()

    base_time = datetime.now()
    date_str = base_time.strftime("%Y-%m-%d")           # 2026-12-24
    bronze_dir = f"{BRONZE_BASE_DIR}/dt={date_str}"     # /data_lake/bronze/dt=2026-12-24
    os.makedirs(bronze_dir, exist_ok=True)
    bronze_path = f"{bronze_dir}/events.jsonl"

    categories = ["Elektronik", "Moda", "Ev & Yaşam", "Spor", "Kitap"]
    cities = ["İstanbul", "Ankara", "İzmir", "Antalya", "Bursa"]
    multi_city_plan = {10: "İstanbul", 15: "Antalya", 20: "Ankara"}
    counter = 0

    with open(bronze_path, "a", encoding = "utf-8") as bronze_file:
        for sec in range(60):
            current_dt = base_time + timedelta(seconds = sec)

            # --- Saniyede 25 normal organik kullanıcı olayı ---
            for _ in range(25):
                counter += 1
                ev_type = random.choices(
                    ["view", "add_to_cart", "purchase"],
                    weights = [0.60, 0.25, 0.15], 
                    k = 1
                )[0]

                if ev_type == "purchase":
                    status = random.choices(["completed", "returned"], weights = [0.90, 0.10], k = 1)[0]

                    # %2 ihtimalle negatif bozuk fiyat
                    amount = -50.0 if random.random() < 0.02 else round(random.uniform(150.0, 4500.0), 2)
                else: 
                    status = "none"
                    amount = 0.0

                event = {
                    "event_id": f"evt-{date_str}-{counter:06d}",
                    "user_id": f"user_{random.randint(1, 150):03d}",
                    "event_type": ev_type,
                    "category": random.choice(categories),
                    "city": random.choice(cities),
                    "order_status": status,
                    "amount": amount,
                    "event_ts": fmt_ts(current_dt),
                }

                emit_event(producer, bronze_file, event)

            # --- FRAUD 1 - İmkansız Seyehat (10, 15 ve 20. saniyede 3 farklı şehirden aynı kart)
            if sec in multi_city_plan:
                counter += 1
                fraud_city = multi_city_plan[sec]
                logging.warning(f"[FRAUD-1 IMKANSIZ SEYEHAT] t = {sec}s | user_clone_88 -> {fraud_city}")
                emit_event(producer, bronze_file, {
                    "event_id": f"fraud-1-{counter:06d}",
                    "user_id": "user_clone_88",
                    "event_type": "purchase",
                    "category": "Elektronik",
                    "city": fraud_city,
                    "order_status": "completed",
                    "amount": 4500.0,
                    "event_ts": fmt_ts(current_dt),
                })

            # --- FRAUD 2 - Bölünmüş Hızlı Çekim (12 sn içinde 5 x 5.500 TL = 27.500 TL)
            if sec in (30, 33, 36, 39, 42):
                counter += 1
                logging.warning(f"[FRAUD-2 HIZLI BÖLÜNMÜŞ ÇEKİM] t={sec}s | user_burst_99 -> 5500 TL")
                emit_event(producer, bronze_file, {
                    "event_id": f"fraud2-{counter:06d}",
                    "user_id": "user_burst_99",
                    "event_type": "purchase",
                    "category": "Elektronik",
                    "city": "İstanbul",
                    "order_status": "completed",
                    "amount": 5500.0,
                    "event_ts": fmt_ts(current_dt),
                })

            producer.flush()
            time.sleep(0.1)

        future_dt = base_time + timedelta(seconds = 100)
        for i in range(10):
            producer.send(TOPIC_NAME, key = f"wm_{i}", value = {
                "event_id": f"wm-{i}",
                "user_id": f"wm_{i}",
                "event_type": "view",
                "category": "Elektronik",
                "city": "İstanbul",
                "order_status": "none",
                "amount": 0.0,
                "event_ts": fmt_ts(future_dt),
            })

    producer.flush()
    producer.close()
    logging.info(f"Simülasyon tamamlandı! Toplam {counter} olay Kafka ve Bronze gölüne yazıldı.")

if __name__ == "__main__":
    run_simulation()