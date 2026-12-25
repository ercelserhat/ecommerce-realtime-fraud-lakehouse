# 🛒 E-Commerce Real-Time Fraud Detection & Medallion Lakehouse Platform

Gerçek zamanlı sipariş/tıklama akışlarını (**Apache Kafka + Apache Flink**) milisaniyeler içinde analiz ederek kredi kartı sahtekarlıklarını yakalayan; eşzamanlı olarak ham olayları **Medallion (Bronze ➔ Silver ➔ Gold)** mimarisiyle (**Apache Spark + Apache Airflow**) işleyip veri kalite kapılarından geçirerek **PostgreSQL**, **Grafana** ve **Metabase** üzerinde sunan uçtan uca veri mühendisliği platformu.

---

## 🏗️ Mimari Tasarım (Lambda + Medallion Architecture)

Platform, gerçek dünyadaki e-ticaret sistemlerinin iki temel ihtiyacını tek çatı altında çözer:
1. **🔴 Hız Katmanı (Speed Layer — Acil Müdahale):** Sahte kart işlemleri gece yarısı batch raporunu bekleyemez. Flink; `Event-Time` ve `3sn Watermark` kullanarak `10sn TUMBLE` pencerelerde canlı dönüşüm hunisini, `30sn / 10sn HOP` kayan pencerelerde ise çift kurallı sahtekarlık alarmlarını PostgreSQL'e `Upsert` eder.
2. **🔵 Yığın Katmanı (Batch Layer — Kesin Muhasebe & Tarihsel Analitik):** Günlük ham JSONL arşivi PySpark ile tekilleştirilir, bozuk/negatif tutarlı kayıtlar **Karantina (`silver/quarantine`)** katmanına ayrılır, temiz veriler sıkıştırılmış **Parquet (`silver/clean_events`)** olarak arşivlenir ve iadeler düşülerek kesin günlük net ciro ile müşteri **RFM (`Champions`, `Loyal`, `Potential`, `At Risk`)** segmentleri hesaplanır.

```mermaid
flowchart LR
    SIM["Python Dual-Sink Simulator"] -->|"Canlı JSON Olayları"| KFK["Apache Kafka 3.9 (KRaft)"]
    SIM -->|"Ham Arşiv (.jsonl)"| BRZ[("Data Lake: Bronze")]

    KFK --> FLK["Apache Flink 1.19 (Stateful SQL)"]
    FLK -->|"10s TUMBLE & 30s HOP Upsert"| PGRT[("PostgreSQL 16: rt_* Tabloları")]
    PGRT --> GRF["Grafana 11.3 (:3000 Canlı Kokpit)"]

    BRZ --> SPK["PySpark 3.5 (Medallion İşleme)"]
    AIR["Apache Airflow 2.10 (:8080 Orkestrasyon & DQ)"] -.->|"Tetikler & Denetler"| SPK
    SPK -->|"Hatalı Kayıtlar"| QRN[("Data Lake: Silver Quarantine")]
    SPK -->|"Temiz Parquet"| SLV[("Data Lake: Silver Clean")]
    SLV --> SPK
    SPK -->|"Idempotent DELETE + APPEND"| PGGOLD[("PostgreSQL 16: gold_* & audit")]
    PGGOLD --> MTB["Metabase (:3001 Yönetici BI)"]
```

---

## 🛠️ Teknoloji Yığını ve Mühendislik Kararları

| Katman | Teknoloji | Mimari Rolü ve Öne Çıkan Özellik |
| :--- | :--- | :--- |
| **Mesaj Omurgası** | Apache Kafka `3.9.0` | ZooKeeper bağımlılığı olmayan modern **KRaft** modu |
| **Akış İşleme** | Apache Flink `1.19.1` | `WATERMARK`, `TUMBLE` (10sn ciro) ve `HOP` (30sn/10sn çift kurallı Fraud) |
| **Yığın İşleme** | PySpark `3.5.3` | `dropDuplicates`, Karantina ayrımı, Parquet sıkıştırma ve RFM segmentasyonu |
| **Orkestrasyon** | Apache Airflow `2.10.4` | `LocalExecutor`, `FileSensor`, paralel **Data Quality (DQ)** kapıları ve denetim kaydı |
| **Veri Ambarı** | PostgreSQL `16` | İzole veritabanları (`ecommerce_dw`, `airflow_meta`, `metabase_meta`) |
| **Görselleştirme** | Grafana `11.3` & Metabase `v0.51` | Kod ile şifresiz otomatik kurulum (`Provisioning`) + Self-Servis Yönetici BI |
| **Altyapı** | Docker Compose Profiles | 16 GB RAM'li bilgisayarlarda bile modüler çalışabilen `stream`, `batch`, `bi` profilleri |

---

## 🚨 Yakalanan Canlı Fraud Kuralları ve Veri Kalitesi

* **`IMPOSSIBLE_TRAVEL_MULTI_CITY` (İmkansız Seyahat / Kart Klonlama):** Aynı kullanıcının 30 saniyelik kayan pencere içinde **2 veya daha fazla farklı şehirden** (`COUNT(DISTINCT city) >= 2`) ödeme yapması.
* **`HIGH_VELOCITY_SPLIT_TX` (Yüksek Hızlı Bölünmüş İşlem):** Aynı kullanıcının tek şehirde 30 saniye içinde **4+ ardışık ödeme** ve toplam **3.000 TL üzeri** harcama yapması.
* **Medallion Karantina & Idempotency:** Negatif/sıfır tutarlı (`<= 0`) bozuk siparişler silinmez; denetim için `silver/quarantine` Parquet dizinine ayrılır. Gold tablolara yazım öncesi ilgili `report_date` temizlenerek (`clear_gold_partition`) boru hattı **%100 Idempotent** (tekrar çalıştırılabilir) hale getirilmiştir.

---

## 📂 Proje Klasör Yapısı

```text
01_ecommerce_fraud_platform/
├── .env.example                 # Ortam değişkenleri şablonu (şifre içermez)
├── docker-compose.yml           # Modüler profilli (stream / batch / bi / all) altyapı
├── sql/
│   └── 01_init_platform.sql     # İzole veritabanları, rt_*, gold_* ve audit şemaları
├── simulator/                   # Kafka + Bronze Data Lake çift hedefli olay üreteci
├── flink/
│   ├── Dockerfile               # Kafka ve JDBC konektörlü Flink 1.19 imajı
│   └── jobs/fraud_and_funnel_engine.sql
├── airflow/
│   └── Dockerfile               # OpenJDK 17 + PySpark 3.5.3 entegre Airflow imajı
├── spark_jobs/
│   └── ecommerce_batch_medallion.py
├── dags/
│   └── ecommerce_medallion_dag.py
└── grafana/
    ├── dashboards/ecommerce_live_cockpit.json
    └── provisioning/            # Otomatik PostgreSQL datasource & dashboard ayarları
```

---

## 🚀 Hızlı Kurulum ve Çalıştırma (Quickstart)

### 1. Ortam Değişkenlerini Hazırlayın
```bash
cp .env.example .env
# .env dosyasındaki CHANGE_ME alanlarını kendi yerel şifrelerinizle güncelleyin
```

### 2. Çekirdek Veri Ambarını Başlatın (PostgreSQL 16)
```bash
docker compose up -d postgres_dw
```

### 3. Canlı Akış & Fraud Katmanını Çalıştırın (`stream` Profili)
```bash
docker compose --profile stream up --build -d

# Flink SQL sürekli akış ve Fraud motorunu kümeye gönderin:
docker exec ecom_flink_jobmanager bash -c '
  sed -e "s/__PG_DB__/$POSTGRES_DB/g" \
      -e "s/__PG_USER__/$POSTGRES_USER/g" \
      -e "s/__PG_PASS__/$POSTGRES_PASSWORD/g" \
      /opt/flink/jobs/fraud_and_funnel_engine.sql > /tmp/run_job.sql &&
  /opt/flink/bin/sql-client.sh -f /tmp/run_job.sql &&
  rm -f /tmp/run_job.sql
'
```
* **Flink Web UI:** `http://localhost:8081`
* **Grafana Canlı Fraud Kokpiti:** `http://localhost:3000`

### 4. Medallion Batch & Veri Kalite Hattını Çalıştırın (`batch` Profili)
*(16 GB RAM'li sistemlerde isteğe bağlı olarak önce `docker compose --profile stream stop kafka flink-jobmanager flink-taskmanager` ile akış katmanını dinlenmeye alabilirsiniz.)*
```bash
docker compose --profile batch up --build -d
```
* **Airflow Web UI:** `http://localhost:8080` (`ecommerce_medallion_daily` DAG'ı otomatik tetiklenir).

### 5. Yönetici BI ve Görselleştirme Katmanı (`bi` Profili)
```bash
docker compose --profile bi up -d
```
* **Grafana Operasyon Kokpiti:** `http://localhost:3000`
* **Metabase Self-Servis BI:** `http://localhost:3001` (PostgreSQL Host: `postgres_dw`, DB: `ecommerce_dw`)