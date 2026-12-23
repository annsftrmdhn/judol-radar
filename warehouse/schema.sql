-- Skema PostgreSQL untuk data gold (dimuat oleh warehouse/load_gold_data.py).
-- Dijalankan otomatis saat container postgres pertama kali dibuat (lihat docker-compose.yml),
-- dan aman dijalankan ulang (IF NOT EXISTS).

CREATE TABLE IF NOT EXISTS gold_comments (
    comment_id       TEXT PRIMARY KEY,
    video_id         TEXT,
    video_title      TEXT,
    channel_id       TEXT,
    published_at     TIMESTAMP,
    text_clean       TEXT,
    like_count       INTEGER,
    predicted_label  TEXT NOT NULL,          -- judol | bukan
    confidence       DOUBLE PRECISION,
    model_version    TEXT
);
CREATE INDEX IF NOT EXISTS idx_gold_comments_label ON gold_comments (predicted_label);
CREATE INDEX IF NOT EXISTS idx_gold_comments_video ON gold_comments (video_id);
CREATE INDEX IF NOT EXISTS idx_gold_comments_published ON gold_comments (published_at);

CREATE TABLE IF NOT EXISTS gold_transaction_risk (
    transaction_id   TEXT PRIMARY KEY,
    "timestamp"      TIMESTAMP,
    date             DATE,
    sender_id        TEXT,
    receiver_id      TEXT,
    amount           BIGINT,
    description      TEXT,
    risk_score       INTEGER,                -- 0..100
    risk_level       TEXT NOT NULL,          -- low | medium | high
    rule_flags       TEXT                    -- contoh: COLLECTOR_RECEIVER|NIGHT_SMALL
);
CREATE INDEX IF NOT EXISTS idx_gtr_level ON gold_transaction_risk (risk_level);
CREATE INDEX IF NOT EXISTS idx_gtr_receiver ON gold_transaction_risk (receiver_id);
CREATE INDEX IF NOT EXISTS idx_gtr_date ON gold_transaction_risk (date);

CREATE TABLE IF NOT EXISTS risky_accounts (
    receiver_id              TEXT PRIMARY KEY,
    small_in_count           BIGINT,
    small_in_unique_senders  BIGINT,
    small_in_night_ratio     DOUBLE PRECISION,
    small_in_total           BIGINT,
    in_total                 BIGINT,
    out_big_total            BIGINT
);

CREATE TABLE IF NOT EXISTS trend_spam_daily (
    date             DATE PRIMARY KEY,
    total_comments   BIGINT,
    judol_comments   BIGINT,
    judol_ratio      DOUBLE PRECISION
);

CREATE TABLE IF NOT EXISTS trend_spam_hourly (
    hour             INTEGER PRIMARY KEY,
    total_comments   BIGINT,
    judol_comments   BIGINT
);

CREATE TABLE IF NOT EXISTS top_keywords (
    keyword          TEXT PRIMARY KEY,
    freq             BIGINT
);

CREATE TABLE IF NOT EXISTS top_videos (
    video_id         TEXT PRIMARY KEY,
    video_title      TEXT,
    total_comments   BIGINT,
    judol_comments   BIGINT,
    judol_ratio      DOUBLE PRECISION
);

CREATE TABLE IF NOT EXISTS trend_access_paths (
    path             TEXT PRIMARY KEY,
    hits             BIGINT,
    unique_visitors  BIGINT,
    error_rate       DOUBLE PRECISION
);

-- Hasil Spark Structured Streaming (processing/spark_streaming.py --postgres), diisi terus selama demo.
CREATE TABLE IF NOT EXISTS stream_comments (
    comment_id       TEXT PRIMARY KEY,
    video_id         TEXT,
    video_title      TEXT,
    published_at     TIMESTAMP,
    text_clean       TEXT,
    predicted_label  TEXT NOT NULL,          -- judol | bukan
    confidence       DOUBLE PRECISION,       -- kosong kalau memakai skor kata kunci
    keyword_score    DOUBLE PRECISION,
    processed_at     TIMESTAMP
);
CREATE INDEX IF NOT EXISTS idx_stream_comments_label ON stream_comments (predicted_label);
CREATE INDEX IF NOT EXISTS idx_stream_comments_processed ON stream_comments (processed_at);

CREATE TABLE IF NOT EXISTS stream_receiver_windows (
    window_start          TIMESTAMP,
    receiver_id           TEXT,
    tx_count              BIGINT,
    small_tx_count        BIGINT,
    unique_small_senders  BIGINT,
    night_ratio           DOUBLE PRECISION,
    total_amount          BIGINT,
    is_alert              BOOLEAN,
    processed_at          TIMESTAMP,
    PRIMARY KEY (window_start, receiver_id)
);
CREATE INDEX IF NOT EXISTS idx_srw_alert ON stream_receiver_windows (is_alert, window_start);
