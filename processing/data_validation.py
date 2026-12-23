"""Validasi data terhadap Data Contract (kolom wajib, null, duplikat, jumlah baris).

    python processing/data_validation.py --layer silver
    python processing/data_validation.py --layer gold
    python processing/data_validation.py --layer all

Laporan JSON disimpan di docs/testing/validation_report_<layer>.json (bisa dipakai sebagai
bukti pengujian di laporan). Exit code 1 kalau ada dataset yang gagal, supaya Airflow berhenti.
"""
import argparse
import json
import sys
from datetime import datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pyspark.sql import functions as F  # noqa: E402

from config.oci_config import ROOT, layer_path  # noqa: E402
from config.spark_config import get_spark  # noqa: E402

# (layer, nama folder) -> (kolom wajib sesuai Data Contract, kolom id unik atau None)
CONTRACT = {
    ("silver", "comments"): (["comment_id", "video_id", "channel_id", "published_at", "text", "like_count"], "comment_id"),
    ("silver", "transactions"): (["transaction_id", "timestamp", "amount", "sender_id", "receiver_id",
                                  "description", "channel"], "transaction_id"),
    ("silver", "access_logs"): (["timestamp", "ip_hash", "path", "user_agent", "status_code"], None),
    ("gold", "comments"): (["comment_id", "text_clean", "predicted_label", "confidence", "model_version"], "comment_id"),
    ("gold", "transaction_risk"): (["transaction_id", "risk_score", "risk_level", "rule_flags"], "transaction_id"),
}
NOT_NULL_ID = True


def check_dataset(spark, layer, name, required, id_col):
    result = {"dataset": f"{layer}/{name}", "status": "PASS", "problems": []}
    try:
        df = spark.read.parquet(layer_path(layer, name))
    except Exception as exc:
        result.update(status="FAIL", rows=0, problems=[f"tidak bisa dibaca: {str(exc).splitlines()[0]}"])
        return result
    rows = df.count()
    result["rows"] = rows
    missing = [c for c in required if c not in df.columns]
    if missing:
        result["problems"].append(f"kolom wajib hilang: {missing}")
    if rows == 0:
        result["problems"].append("dataset kosong")
    present = [c for c in required if c in df.columns]
    nulls = {}
    if present and rows:
        agg = df.select([F.sum(F.col(c).isNull().cast("int")).alias(c) for c in present]).first().asDict()
        nulls = {c: int(v or 0) for c, v in agg.items()}
        for c, v in nulls.items():
            if v and (c == id_col or c in ("timestamp", "amount")):
                result["problems"].append(f"{c} punya {v} nilai null")
    result["null_counts"] = nulls
    if id_col and id_col in df.columns and rows:
        dup = rows - df.select(id_col).distinct().count()
        result["duplicate_ids"] = dup
        if dup:
            result["problems"].append(f"{dup} id duplikat")
    if result["problems"]:
        result["status"] = "FAIL"
    return result


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--layer", choices=["silver", "gold", "all"], default="silver")
    ap.add_argument("--report-dir", default=str(ROOT / "docs" / "testing"))
    args = ap.parse_args(argv)

    spark = get_spark("judol-data-validation")
    layers = ["silver", "gold"] if args.layer == "all" else [args.layer]
    failed = 0
    for layer in layers:
        results = [check_dataset(spark, l, n, req, idc)
                   for (l, n), (req, idc) in CONTRACT.items() if l == layer]
        for r in results:
            note = "; ".join(r["problems"]) or "ok"
            print(f"[{r['status']}] {r['dataset']}: {r.get('rows', 0):,} baris | {note}")
        failed += sum(r["status"] == "FAIL" for r in results)
        report = {"layer": layer, "checked_at": datetime.now().isoformat(timespec="seconds"), "results": results}
        out = Path(args.report_dir)
        out.mkdir(parents=True, exist_ok=True)
        (out / f"validation_report_{layer}.json").write_text(json.dumps(report, indent=2, ensure_ascii=False), encoding="utf-8")
    spark.stop()
    if failed:
        sys.exit(1)


if __name__ == "__main__":
    main()
