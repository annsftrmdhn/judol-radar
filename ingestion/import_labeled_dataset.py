"""Impor dataset komentar berlabel eksternal (CSV: text,label) ke Bronze.

Dataset ini bukan hasil API kita, jadi disimpan terpisah dari data/bronze/comments/ dengan
source=external_labeled. Tujuannya untuk melatih dan mengevaluasi klasifikasi komentar.

Pembersihan ringan: teks kosong dibuang, duplikat (setelah huruf kecil dan rapikan spasi) dibuang,
dan teks dengan label bertentangan dibuang seluruhnya. Label 1 -> "judol", 0 -> "bukan".

Contoh:
    python ingestion/import_labeled_dataset.py data/external/yt_6500.csv --name yt_6500

Keluaran: data/bronze/external_labeled/<name>/labeled_comments.jsonl
Catat asal dan lisensi dataset di laporan. Folder data/ tidak ikut git.
"""
import argparse
import csv
import hashlib
import json
import re
import sys
from collections import Counter, defaultdict
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from config import oci_config  # noqa: E402

LABELS = {"1": "judol", "0": "bukan"}


def norm_key(text):
    return re.sub(r"\s+", " ", text).strip().lower()


def load(path):
    groups, stats = defaultdict(list), Counter()
    with open(path, encoding="utf-8-sig", newline="") as fh:
        for row in csv.DictReader(fh):
            stats["baris_asli"] += 1
            text, label = (row.get("text") or "").strip(), (row.get("label") or "").strip()
            if not text or label not in LABELS:
                stats["dibuang_kosong_atau_label_tidak_valid"] += 1
                continue
            groups[norm_key(text)].append((text, LABELS[label]))
    return groups, stats


def main(argv=None):
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("csv_path")
    ap.add_argument("--name", default=None, help="nama dataset (default: nama file)")
    args = ap.parse_args(argv)

    name = args.name or Path(args.csv_path).stem
    groups, stats = load(args.csv_path)
    out = oci_config.local_path("bronze", "external_labeled", name, "labeled_comments.jsonl")
    out.parent.mkdir(parents=True, exist_ok=True)
    kept = Counter()
    with open(out, "w", encoding="utf-8") as f:
        for key, items in groups.items():
            labels = {lab for _, lab in items}
            if len(labels) > 1:
                stats["dibuang_label_bertentangan"] += 1
                continue
            stats["duplikat_dibuang"] += len(items) - 1
            text, label = items[0]
            rec = {"comment_id": "EXT_" + hashlib.sha1(key.encode("utf-8")).hexdigest()[:16], "text": text,
                   "label": label, "source": "external_labeled", "dataset": name, "synthetic": False}
            f.write(json.dumps(rec, ensure_ascii=False) + "\n")
            kept[label] += 1
    for k, v in stats.items():
        print(f"{k}: {v:,}")
    print(f"disimpan: {sum(kept.values()):,} baris unik {dict(kept)} -> {out}")
    uri = oci_config.publish(out, "bronze")
    if uri:
        print("Diunggah ke", uri)
    return sum(kept.values())


if __name__ == "__main__":
    main()
