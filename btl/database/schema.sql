-- SentinelAI Data Warehouse Schema
-- Designed for PostgreSQL & SQLite compatibility

CREATE TABLE IF NOT EXISTS products (
    product_id VARCHAR(100) PRIMARY KEY,
    product_name VARCHAR(255) NOT NULL,
    brand VARCHAR(100) NOT NULL,
    category VARCHAR(100) NOT NULL,
    subcategory VARCHAR(100),
    price NUMERIC(15, 2) NOT NULL,
    currency VARCHAR(10),
    rating NUMERIC(3, 2),
    review_count INTEGER,
    seller VARCHAR(255),
    source VARCHAR(100),
    normalization_status VARCHAR(30),
    normalization_errors TEXT,
    time_available BOOLEAN,
    ingestion_time_available BOOLEAN,
    price_raw TEXT,
    created_at_raw TEXT,
    updated_at_raw TEXT,
    timestamp_raw TEXT,
    ingested_at_raw TEXT,
    ingested_at TIMESTAMP,
    created_at TIMESTAMP,
    updated_at TIMESTAMP
);

CREATE TABLE IF NOT EXISTS product_daily_stats (
    date DATE NOT NULL,
    product_id VARCHAR(100) NOT NULL,
    review_count INTEGER DEFAULT 0,
    avg_rating NUMERIC(3, 2),
    min_price NUMERIC(15, 2),
    max_price NUMERIC(15, 2),
    avg_price NUMERIC(15, 2),
    rating_std NUMERIC(4, 2),
    positive_ratio NUMERIC(5, 4),
    negative_ratio NUMERIC(5, 4),
    run_id VARCHAR(100),
    source_run_id VARCHAR(100),
    data_as_of DATE,
    time_available BOOLEAN,
    rating_sample_size INTEGER,
    weighted_avg_rating NUMERIC(3,2),
    price_source VARCHAR(30),
    PRIMARY KEY (date, product_id)
);

CREATE TABLE IF NOT EXISTS brand_daily_stats (
    date DATE NOT NULL,
    brand VARCHAR(100) NOT NULL,
    product_count INTEGER DEFAULT 0,
    review_count INTEGER DEFAULT 0,
    avg_rating NUMERIC(3, 2),
    avg_price NUMERIC(15, 2),
    run_id VARCHAR(100),
    source_run_id VARCHAR(100),
    data_as_of DATE,
    time_available BOOLEAN,
    rating_sample_size INTEGER,
    weighted_avg_rating NUMERIC(3,2),
    PRIMARY KEY (date, brand)
);

CREATE TABLE IF NOT EXISTS category_daily_stats (
    date DATE NOT NULL,
    category VARCHAR(100) NOT NULL,
    product_count INTEGER DEFAULT 0,
    review_count INTEGER DEFAULT 0,
    avg_rating NUMERIC(3, 2),
    avg_price NUMERIC(15, 2),
    run_id VARCHAR(100),
    source_run_id VARCHAR(100),
    data_as_of DATE,
    time_available BOOLEAN,
    rating_sample_size INTEGER,
    weighted_avg_rating NUMERIC(3,2),
    PRIMARY KEY (date, category)
);

CREATE TABLE IF NOT EXISTS anomaly_events (
    event_id VARCHAR(100) PRIMARY KEY,
    entity_type VARCHAR(50) NOT NULL,
    entity_id VARCHAR(100) NOT NULL,
    anomaly_type VARCHAR(50) NOT NULL,
    score DOUBLE PRECISION NOT NULL,
    timestamp TIMESTAMP NOT NULL,
    description TEXT,
    run_id VARCHAR(100),
    data_quality_status VARCHAR(30),
    baseline_window_hours INTEGER,
    baseline_window_days INTEGER,
    baseline_sample_size INTEGER,
    baseline_sample_unit VARCHAR(30),
    baseline_method VARCHAR(30),
    baseline_start TIMESTAMP,
    baseline_end TIMESTAMP,
    baseline_observed_days INTEGER,
    current_sample_size INTEGER,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS data_quality_metrics (
    batch_id VARCHAR(100) PRIMARY KEY,
    dataset_name VARCHAR(100) NOT NULL,
    records_received INTEGER NOT NULL,
    records_valid INTEGER NOT NULL,
    records_invalid INTEGER NOT NULL,
    records_quarantined INTEGER,
    records_missing_observation_time INTEGER,
    untimed_silver_count INTEGER,
    normalization_error_counts TEXT,
    quarantine_reason_counts TEXT,
    records_duplicate INTEGER NOT NULL,
    records_missing INTEGER NOT NULL,
    dq_score NUMERIC(5, 2) NOT NULL,
    processing_time_ms INTEGER,
    run_id VARCHAR(100),
    timing_status VARCHAR(30),
    intra_batch_duplicate_count INTEGER DEFAULT 0,
    cross_batch_duplicate_count INTEGER DEFAULT 0,
    timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS pipeline_metrics (
    metric_id VARCHAR(100) PRIMARY KEY,
    stage VARCHAR(50) NOT NULL,
    metric_name VARCHAR(100) NOT NULL,
    metric_value NUMERIC(15, 4) NOT NULL,
    unit VARCHAR(50),
    timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_prod_daily_date ON product_daily_stats(date);
CREATE INDEX IF NOT EXISTS idx_brand_daily_date ON brand_daily_stats(date);
CREATE INDEX IF NOT EXISTS idx_cat_daily_date ON category_daily_stats(date);
CREATE INDEX IF NOT EXISTS idx_anomaly_timestamp ON anomaly_events(timestamp);

CREATE TABLE IF NOT EXISTS price_daily_stats (
    date DATE NOT NULL,
    product_id VARCHAR(100) NOT NULL,
    min_price NUMERIC(15, 2),
    max_price NUMERIC(15, 2),
    avg_price NUMERIC(15, 2),
    price_std NUMERIC(15, 2),
    data_points INTEGER DEFAULT 0,
    run_id VARCHAR(100),
    source_run_id VARCHAR(100),
    data_as_of DATE,
    time_available BOOLEAN,
    PRIMARY KEY (date, product_id)
);

CREATE INDEX IF NOT EXISTS idx_price_daily_date ON price_daily_stats(date);

CREATE TABLE IF NOT EXISTS reviews (
    review_id VARCHAR(100) PRIMARY KEY,
    product_id VARCHAR(100) NOT NULL,
    user_id VARCHAR(100),
    rating NUMERIC(3, 2),
    review_title TEXT,
    review_text TEXT,
    review_date DATE,
    sentiment VARCHAR(20),
    verified_purchase BOOLEAN,
    helpful_count INTEGER,
    source VARCHAR(100),
    normalization_status VARCHAR(30),
    normalization_errors TEXT,
    time_available BOOLEAN,
    ingestion_time_available BOOLEAN,
    rating_raw TEXT,
    review_date_raw TEXT,
    ingested_at_raw TEXT,
    ingested_at TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_reviews_product_id ON reviews(product_id);
CREATE INDEX IF NOT EXISTS idx_reviews_date ON reviews(review_date);


-- Independent public web content; never represented as product reviews.
CREATE TABLE IF NOT EXISTS articles (
    article_id TEXT PRIMARY KEY, source_group TEXT NOT NULL, source_name TEXT NOT NULL,
    source_url TEXT NOT NULL, acquisition_method TEXT NOT NULL, title TEXT NOT NULL,
    body TEXT NOT NULL, published_at TIMESTAMP, collected_at TIMESTAMP NOT NULL,
    content_sha256 TEXT NOT NULL, run_id TEXT NOT NULL,
    content_fingerprint TEXT, current_version INTEGER,
    first_seen_run_id TEXT, last_seen_run_id TEXT
);
-- Only snapshots actually observed after history was enabled are recorded.
-- A version is append-only; collection clocks and provenance belong to it.
CREATE TABLE IF NOT EXISTS article_versions (
    article_id TEXT NOT NULL, version_number INTEGER NOT NULL,
    content_fingerprint TEXT NOT NULL, run_id TEXT NOT NULL,
    source_group TEXT NOT NULL, source_name TEXT NOT NULL, source_url TEXT NOT NULL,
    acquisition_method TEXT NOT NULL, title TEXT NOT NULL, body TEXT NOT NULL,
    published_at TIMESTAMP, published_at_raw TEXT, publication_time_precision TEXT,
    collected_at TIMESTAMP NOT NULL, collected_at_raw TEXT, content_sha256 TEXT NOT NULL,
    evidence_sha256 TEXT, source_record_id TEXT, evidence_ref TEXT, parser_version TEXT,
    schema_version TEXT, collection_run_id TEXT, original_acquisition_method TEXT,
    PRIMARY KEY(article_id, version_number)
);
CREATE TABLE IF NOT EXISTS article_daily_stats (
    date DATE NOT NULL, source_name TEXT NOT NULL, article_count INTEGER NOT NULL,
    total_text_characters INTEGER NOT NULL, run_id TEXT NOT NULL,
    PRIMARY KEY(date, source_name)
);
CREATE TABLE IF NOT EXISTS article_pipeline_runs (
    run_id TEXT PRIMARY KEY, manifest_json TEXT NOT NULL
);
