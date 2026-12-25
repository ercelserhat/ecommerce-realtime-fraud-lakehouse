from datetime import datetime, timedelta
import json
import logging
import os
import uuid

import psycopg2
from airflow import DAG
from airflow.decorators import task
from airflow.operators.bash import BashOperator
from airflow.sensors.filesystem import FileSensor


def get_dw_conn():
    return psycopg2.connect(
        host = os.getenv("POSTGRES_HOST", "postgres_dw"),
        port = int(os.getenv("POSTGRES_PORT", "5432")),
        dbname = os.getenv("POSTGRES_DB", "ecommerce_dw"),
        user = os.getenv("POSTGRES_USER", "serhat_bde"),
        password = os.getenv("POSTGRES_PASSWORD", "")
    )

default_args = {
    "owner": "serhat_data_eng",
    "retries": 1,
    "retry_delay": timedelta(minutes = 1)
}

with DAG(
    dag_id = "ecommerce_medallion_daily",
    description = "Bronze JSONL -> Silver Parquet & Quarantine -> Gold PostgreSQL + DQ Audit",
    default_args = default_args,
    start_date = datetime(2026, 12, 23),
    schedule = "@daily",
    catchup = False,
    max_active_runs = 1,
    tags = ["capstone", "medallion", "pyspark"]
) as dag:
    @task
    def ensure_bronze_partition(ds: str) -> str:
        bronze_dir = f"/data_lake/bronze/dt={ds}"
        bronze_file = f"{bronze_dir}/events.jsonl"

        if os.path.exists(bronze_file) and os.path.getsize(bronze_file) > 0:
            logging.info(f"Mevcut simülatör Bronze verisi bulundu: {bronze_file}")
            return bronze_file
        
        logging.warning(f"{bronze_file} bulunamadı; demo/test için örnek Bronze verisi üretiliyor...")
        os.makedirs(bronze_dir, exist_ok = True)
        sample_events = [
            {
                "event_id": str(uuid.uuid4()),
                "user_id": f"user_{(i % 15) + 1:03d}",
                "event_type": "view" if i % 3 == 0 else ("add_to_cart" if i % 3 == 1 else "purchase"),
                "category": ["Elektronik", "Moda", "Ev_Yasam", "Spor"][i % 4],
                "city": ["Istanbul", "Ankara", "Izmir"][i % 3],
                "order_status": "returned" if i % 11 == 0 else "completed",
                "amount": -50.0 if i == 5 else round(150.0 + (i * 37.5), 2),
                "event_ts": f"{ds}T12:00:{i % 60:02d}"
            }
            for i in range(120)
        ]
        with open(bronze_file, "w", encoding = "utf-8") as bf:
            for ev in sample_events:
                bf.write(json.dumps(ev) + "\n")
        
        return bronze_file

    wait_bronze_file = FileSensor(
        task_id = "wait_bronze_file",
        filepath = "/data_lake/bronze/dt={{ ds }}/events.jsonl",
        fs_conn_id="fs_default",
        poke_interval = 5,
        timeout = 60, 
        mode = "poke"
    )

    run_spark_medallion = BashOperator(
        task_id = "run_spark_medallion",
        bash_command = (
            "spark-submit "
            "--master 'local[2]' "
            "--driver-memory 512m "
            "--jars /opt/jars/postgresql-42.7.4.jar "
            "/opt/airflow/spark_jobs/ecommerce_batch_medallion.py "
            "--process-date {{ ds }}"
        )
    )

    @task
    def dq_check_funnel(ds: str) -> float: 
        conn = get_dw_conn()
        try: 
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT COUNT(*), COALESCE(SUM(net_revenue), 0), COALESCE(MIN(net_revenue), 0)
                    FROM gold_daily_category_funnel
                    WHERE report_date = %s
                    """,
                    (ds,)
                )
                row_count, total_rev, min_rev = cur.fetchone()
        finally:
            conn.close()

        if row_count == 0:
            raise ValueError(f"DQ HATASI: gold_daily_category_funnel tablosunda {ds} için hiç kayıt yok!")
        if float(min_rev) < 0:
            raise ValueError(f"DQ HATASI: Negatif net_revenue tespit edildi ({min_rev})!")
        
        logging.info(f"DQ Funnel BAŞARILI -> Kategori sayısı: {row_count}, Toplam Net Ciro: {total_rev}")
        return float(total_rev)
    
    @task
    def dq_check_rfm(ds: str) -> int: 
        conn = get_dw_conn()
        try:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT COUNT(*) FROM gold_customer_rfm WHERE report_date = %s;",
                    (ds,)
                )
                customer_count = cur.fetchone()[0]
        finally:
            conn.close()
        
        if customer_count == 0:
            raise ValueError(f"DQ HATASI: gold_customer_rfm tablosunda {ds} için müşteri segmenti oluşmadı!")

        logging.info(f"DQ RFM BAŞARILI -> Segmentlenen müşteri sayısı: {customer_count}")
        return int(customer_count)
    
    @task
    def write_audit_log(total_net_revenue: float, ds: str = None, run_id: str = None) -> None:
        metrics_path = f"/data_lake/metrics/dt={ds}/spark_metrics.json"
        with open(metrics_path, "r", encoding = "utf-8") as mf:
            metrics = json.load(mf)
        
        conn = get_dw_conn()
        try: 
            with conn:
                with conn.cursor() as cur: 
                    cur.execute(
                        """
                        INSERT INTO pipeline_audit_log(
                            run_id, report_date, bronze_rows, 
                            clean_silver_rows, quarantined_rows,
                            total_net_revenue, status
                        ) 
                        VALUES (%s, %s, %s, %s, %s, %s, %s)
                        """,
                        (
                            run_id,
                            ds,
                            metrics["bronze_rows"],
                            metrics["clean_silver_rows"],
                            metrics["quarantined_rows"],
                            total_net_revenue,
                            "SUCCESS"
                        )
                    )
        finally:
            conn.close()

        logging.info(f"Denetim kaydı pipeline_audit_log tablosuna yazıldı: {metrics}")
    
    bronze_ready = ensure_bronze_partition(ds="{{ ds }}")
    funnel_rev = dq_check_funnel(ds="{{ ds }}")
    rfm_cnt = dq_check_rfm(ds="{{ ds }}")
    audit_done = write_audit_log(total_net_revenue = funnel_rev)

    bronze_ready >> wait_bronze_file >> run_spark_medallion >> [funnel_rev, rfm_cnt]
    [funnel_rev, rfm_cnt] >> audit_done
