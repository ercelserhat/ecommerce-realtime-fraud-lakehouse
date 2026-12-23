CREATE DATABASE airflow_meta;
CREATE DATABASE metabase_meta;
\connect ecommerce_dw;

CREATE TABLE IF NOT EXISTS rt_funnel_revenue_10s(
    window_start TIMESTAMP NOT NULL,
    window_end TIMESTAMP NOT NULL,
    category VARCHAR(60) NOT NULL,
    view_count BIGINT NOT NULL,
    cart_count BIGINT NOT NULL,
    purchase_count BIGINT NOT NULL,
    gross_revenue NUMERIC(14, 2) NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (window_start, category)
);

CREATE TABLE IF NOT EXISTS rt_fraud_alerts (
    window_start TIMESTAMP NOT NULL,
    window_end TIMESTAMP NOT NULL,
    user_id VARCHAR(50) NOT NULL,
    fraud_type VARCHAR(60) NOT NULL,
    tx_count BIGINT NOT NULL,
    distinct_cities BIGINT NOT NULL,
    total_amount NUMERIC(14, 2) NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (window_start, window_end, user_id, fraud_type)
);

CREATE TABLE IF NOT EXISTS gold_daily_category_funnel(
    report_date DATE NOT NULL,
    category VARCHAR(60) NOT NULL,
    views INT NOT NULL,
    add_to_carts INT NOT NULL,
    completed_orders INT NOT NULL,
    returned_orders INT NOT NULL,
    conversion_rate_pct NUMERIC(6, 2) NOT NULL,
    net_revenue NUMERIC(14, 2) NOT NULL,
    PRIMARY KEY (report_date, category)
);

CREATE TABLE IF NOT EXISTS gold_customer_rfm(
    report_date DATE NOT NULL,
    user_id VARCHAR(50) NOT NULL,
    city VARCHAR(60) NOT NULL,
    recency_days INT NOT NULL,
    frequency_orders INT NOT NULL,
    monetary_spend NUMERIC(14, 2) NOT NULL,
    rfm_segment VARCHAR(40) NOT NULL,
    PRIMARY KEY (report_date, user_id)
);

CREATE TABLE IF NOT EXISTS pipeline_audit_log(
    audit_id SERIAL PRIMARY KEY,
    run_id VARCHAR(150) NOT NULL,
    report_date DATE NOT NULL,
    bronze_rows INT NOT NULL,
    clean_silver_rows INT NOT NULL,
    quarantined_rows INT NOT NULL,
    total_net_revenue NUMERIC(14, 2) NOT NULL,
    status VARCHAR(30) NOT NULL,
    recorded_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_rt_funnel_revenue_10s_window_end ON rt_funnel_revenue_10s(window_end);
CREATE INDEX IF NOT EXISTS idx_rt_fraud_alerts_window_end ON rt_fraud_alerts(window_end);