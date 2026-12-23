-- Query analitik utama untuk dashboard (lihat dashboard/dashboard_documentation.md).
-- Setiap query dipakai oleh satu visual.

-- Q1. Tren komentar judol per hari (line chart)
SELECT date, total_comments, judol_comments, judol_ratio
FROM trend_spam_daily
ORDER BY date;

-- Q2. Jam paling rawan komentar judol (bar chart)
SELECT hour, judol_comments, total_comments
FROM trend_spam_hourly
ORDER BY hour;

-- Q3. 15 kata kunci terbanyak pada komentar judol (bar chart / word list)
SELECT keyword, freq
FROM top_keywords
ORDER BY freq DESC
LIMIT 15;

-- Q4. Video yang paling sering diserang spam judol (tabel)
SELECT video_id, video_title, judol_comments, total_comments, ROUND((judol_ratio * 100)::numeric, 1) AS judol_pct
FROM top_videos
ORDER BY judol_comments DESC
LIMIT 10;

-- Q5. Distribusi level risiko transaksi (pie / bar chart)
SELECT risk_level, COUNT(*) AS jumlah_transaksi, SUM(amount) AS total_nominal
FROM gold_transaction_risk
GROUP BY risk_level
ORDER BY CASE risk_level WHEN 'high' THEN 1 WHEN 'medium' THEN 2 ELSE 3 END;

-- Q6. Rekening berisiko tertinggi: penampung setoran kecil dari banyak pengirim (tabel)
SELECT receiver_id, small_in_unique_senders AS pengirim_unik, small_in_count AS jumlah_setoran,
       ROUND((small_in_night_ratio * 100)::numeric, 1) AS persen_malam, small_in_total AS total_setoran_kecil,
       out_big_total AS total_diteruskan
FROM risky_accounts
ORDER BY small_in_unique_senders DESC
LIMIT 10;

-- Q7. Transaksi risiko tinggi per hari (line chart)
SELECT date, COUNT(*) AS transaksi_high, SUM(amount) AS nominal_high
FROM gold_transaction_risk
WHERE risk_level = 'high'
GROUP BY date
ORDER BY date;

-- Q8. Aturan yang paling sering terpicu (bar chart)
SELECT flag, COUNT(*) AS jumlah
FROM (SELECT unnest(string_to_array(rule_flags, '|')) AS flag FROM gold_transaction_risk WHERE rule_flags <> '') t
GROUP BY flag
ORDER BY jumlah DESC;

-- Q9. Endpoint situs judol paling sering diakses dan tingkat error (tabel)
SELECT path, hits, unique_visitors, ROUND((error_rate * 100)::numeric, 2) AS error_pct
FROM trend_access_paths
ORDER BY hits DESC;

-- Q10. Komentar judol dengan keyakinan model terendah, untuk ditinjau manual
SELECT comment_id, video_id, confidence, LEFT(text_clean, 120) AS cuplikan
FROM gold_comments
WHERE predicted_label = 'judol'
ORDER BY confidence ASC
LIMIT 20;
