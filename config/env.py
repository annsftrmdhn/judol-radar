"""Muat file .env di root repo ke os.environ (tanpa dependensi tambahan).

Variabel yang sudah ada di lingkungan (export, docker compose) tidak ditimpa.
Diimpor otomatis oleh config/oci_config.py dan config/kafka_config.py, jadi semua skrip Python ikut membaca .env.
"""
import os
from pathlib import Path

ENV_FILE = Path(__file__).resolve().parents[1] / ".env"


def load_env(path=ENV_FILE):
    if not Path(path).is_file():
        return
    for line in Path(path).read_text(encoding="utf-8-sig").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, _, value = line.partition("=")
        key, value = key.strip(), value.strip()
        if len(value) >= 2 and value[0] == value[-1] and value[0] in "\"'":
            value = value[1:-1]
        if key and value:  # nilai kosong (mis. YOUTUBE_API_KEY=) tidak dianggap diset
            os.environ.setdefault(key, value)


load_env()
