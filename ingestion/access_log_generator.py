"""Generator log akses situs SIMULASI (teks, format mirip nginx combined log).

Ceritanya: log server sebuah situs promosi judol yang dikunjungi orang dari tautan di kolom
komentar. IP sudah di-hash (ip_hash) mengikuti Data Contract. Ini data simulasi dan harus
ditulis begitu di laporan.

Contoh baris:
a3f9c01b22de - - [01/Nov/2026:23:14:02 +0700] "GET /daftar HTTP/1.1" 200 5123 "https://www.youtube.com/" "Mozilla/5.0 ..."

Kolom yang diurai di silver: timestamp, ip_hash, method, path, status_code, bytes, referrer, user_agent.

Contoh:
    python ingestion/access_log_generator.py --lines 500000 --days 30
"""
import argparse
import hashlib
import sys
from datetime import datetime, timedelta
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import numpy as np  # noqa: E402

from config import oci_config  # noqa: E402

PATHS = ["/", "/daftar", "/login", "/deposit", "/promo/maxwin", "/slot/gacor-hari-ini",
         "/rtp-live", "/withdraw", "/bonus-new-member", "/livechat", "/assets/app.js", "/favicon.ico"]
PATH_P = np.array([14, 9, 10, 6, 7, 16, 12, 4, 6, 3, 9, 4], float)
POST_PATHS = {"/login", "/deposit", "/withdraw"}
REFERRERS = ["https://www.youtube.com/", "https://www.instagram.com/", "https://www.google.com/",
             "https://t.me/", "-"]
REF_P = [0.45, 0.2, 0.12, 0.1, 0.13]
UAS = ["Mozilla/5.0 (Linux; Android 13; SM-A135F) AppleWebKit/537.36 Chrome/120.0 Mobile Safari/537.36",
       "Mozilla/5.0 (iPhone; CPU iPhone OS 17_1 like Mac OS X) AppleWebKit/605.1.15 Mobile/15E148",
       "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/120.0 Safari/537.36",
       "python-requests/2.31.0", "curl/8.4.0"]
UA_P = [0.55, 0.2, 0.2, 0.03, 0.02]
HOUR_W = np.array([8, 8, 7, 5, 3, 2, 1, 1, 1, 1, 1, 1, 2, 2, 2, 2, 2, 3, 3, 4, 5, 7, 8, 9], float)
STATUS = ["200", "302", "404", "403", "500"]
STATUS_P = [0.88, 0.06, 0.04, 0.015, 0.005]
MONTHS = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"]  # selalu Inggris


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--lines", type=int, default=500_000)
    ap.add_argument("--days", type=int, default=30)
    ap.add_argument("--start-date", default="2026-11-01")
    ap.add_argument("--visitors", type=int, default=60_000)
    ap.add_argument("--seed", type=int, default=7)
    ap.add_argument("--out", default=None, help="default data/bronze/access_logs/access.log")
    a = ap.parse_args()

    rng = np.random.default_rng(a.seed)
    start = datetime.fromisoformat(a.start_date)
    n = a.lines
    day = rng.integers(0, a.days, n)
    hour = rng.choice(24, n, p=HOUR_W / HOUR_W.sum())
    sec = np.sort(day * 86400 + hour * 3600 + rng.integers(0, 3600, n))

    visitors = max(50, min(a.visitors, n // 3))
    hashes = [hashlib.sha1(f"visitor-{i}".encode()).hexdigest()[:12] for i in range(visitors)]
    ip_idx = (rng.pareto(1.3, n) * visitors / 30).astype(np.int64) % visitors
    uas_idx = rng.choice(len(UAS), n, p=UA_P)
    paths = rng.choice(len(PATHS), n, p=PATH_P / PATH_P.sum())
    refs = rng.choice(len(REFERRERS), n, p=REF_P)
    status = rng.choice(STATUS, n, p=STATUS_P)
    size = rng.integers(300, 60_000, n)

    out = Path(a.out) if a.out else oci_config.local_path("bronze", "access_logs", "access.log")
    out.parent.mkdir(parents=True, exist_ok=True)
    with open(out, "w", encoding="utf-8") as f:
        for i in range(n):
            t = start + timedelta(seconds=int(sec[i]))
            path = PATHS[paths[i]]
            method = "POST" if path in POST_PATHS else "GET"
            f.write(f'{hashes[ip_idx[i]]} - - [{t:%d}/{MONTHS[t.month - 1]}/{t:%Y:%H:%M:%S} +0700] '
                    f'"{method} {path} HTTP/1.1" {status[i]} {size[i]} "{REFERRERS[refs[i]]}" "{UAS[uas_idx[i]]}"\n')
    print(f"{n:,} baris -> {out} ({out.stat().st_size / 1e6:.0f} MB)")
    if not a.out:
        uri = oci_config.publish(out, "bronze")
        if uri:
            print("Diunggah ke", uri)


if __name__ == "__main__":
    main()
