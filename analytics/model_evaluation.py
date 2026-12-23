"""Evaluasi hasil analitik terhadap kunci jawaban / label manual.

Transaksi : bandingkan gold/transaction_risk dengan kolom is_suspicious (kunci jawaban simulasi).
            Positif = risk_level medium atau high. Juga recall per pola (judol_deposit, judol_forward).
Komentar  : bandingkan gold/comments dengan label manual (--manual-labels). Kalau belum ada label manual
            tetapi ada true_label (data sintetis), pakai true_label dan tandai di laporan.

Keluaran: docs/testing/evaluation_report.json dan evaluation_report.md (bukti pengujian untuk laporan).

    python analytics/model_evaluation.py
"""
import argparse
import json
import sys
from datetime import datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import pandas as pd  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from config import oci_config  # noqa: E402
from config.oci_config import layer_path  # noqa: E402
from config.spark_config import get_spark  # noqa: E402


def prf(tp, fp, fn, tn):
    p = tp / (tp + fp) if tp + fp else 0.0
    r = tp / (tp + fn) if tp + fn else 0.0
    return {"tp": tp, "fp": fp, "fn": fn, "tn": tn, "precision": round(p, 4), "recall": round(r, 4),
            "f1": round(2 * p * r / (p + r), 4) if p + r else 0.0, "accuracy": round((tp + tn) / max(tp + fp + fn + tn, 1), 4)}


def eval_transactions(spark):
    risk = spark.read.parquet(layer_path("gold", "transaction_risk")).select("transaction_id", "risk_level", "risk_score")
    truth = spark.read.parquet(layer_path("silver", "transactions"))
    if "is_suspicious" not in truth.columns:
        return {"skipped": "kolom is_suspicious (kunci jawaban) tidak ada"}
    cols = ["transaction_id", "is_suspicious"] + (["pattern"] if "pattern" in truth.columns else [])
    df = risk.join(truth.select(*cols), "transaction_id").withColumn("pred", (F.col("risk_level") != "low").cast("int"))
    out = {}
    for name, pred in [("medium_atau_high", F.col("pred")), ("hanya_high", (F.col("risk_level") == "high").cast("int"))]:
        c = {r["k"]: r["n"] for r in df.select(F.concat_ws("", F.col("is_suspicious"), pred).alias("k"))
             .groupBy("k").agg(F.count("*").alias("n")).collect()}
        out[name] = prf(c.get("11", 0), c.get("01", 0), c.get("10", 0), c.get("00", 0))
    if "pattern" in df.columns:
        rows = df.filter(F.col("pattern") != "normal").groupBy("pattern").agg(
            F.count("*").alias("n"), F.sum("pred").alias("terdeteksi")).collect()
        out["recall_per_pola"] = {r["pattern"]: round(r["terdeteksi"] / r["n"], 4) for r in rows}
    return out


def eval_comments(spark, manual_csv):
    """Bandingkan prediksi dengan label manual (utama). Kalau tidak ada, pakai true_label komentar sintetis."""
    gold = spark.read.parquet(layer_path("gold", "comments")).select("comment_id", "predicted_label").toPandas()
    truth, basis = None, None
    if manual_csv and Path(manual_csv).exists():
        lab = pd.read_csv(manual_csv)
        lab = lab[lab["label_manual"].isin(["judol", "bukan"])]
        if len(lab):
            truth, basis = lab[["comment_id", "label_manual"]].rename(columns={"label_manual": "truth"}), "label manual"
    if truth is None:
        silver = spark.read.parquet(layer_path("silver", "comments"))
        if "true_label" in silver.columns:
            truth = silver.select("comment_id", F.col("true_label").alias("truth")).toPandas()
            basis = "true_label data sintetis (BUKAN data asli)"
    if truth is None:
        return {"skipped": "tidak ada label manual maupun true_label; isi review_sample.csv dan pakai --manual-labels"}
    m = gold.merge(truth, on="comment_id")
    m = m[m["truth"].isin(["judol", "bukan"])]
    tp = int(((m.truth == "judol") & (m.predicted_label == "judol")).sum())
    fp = int(((m.truth == "bukan") & (m.predicted_label == "judol")).sum())
    fn = int(((m.truth == "judol") & (m.predicted_label == "bukan")).sum())
    tn = int(((m.truth == "bukan") & (m.predicted_label == "bukan")).sum())
    return {"basis": basis, "n": len(m), **prf(tp, fp, fn, tn)}


def to_markdown(report):
    lines = [f"# Laporan Evaluasi ({report['evaluated_at']})", ""]
    c = report["comments"]
    lines += ["## Klasifikasi komentar", ""]
    if "skipped" in c:
        lines.append(f"Dilewati: {c['skipped']}")
    else:
        lines += [f"Dasar evaluasi: {c['basis']} (n={c['n']})", "",
                  "| precision | recall | f1 | accuracy | tp | fp | fn | tn |", "|---|---|---|---|---|---|---|---|",
                  f"| {c['precision']} | {c['recall']} | {c['f1']} | {c['accuracy']} | {c['tp']} | {c['fp']} | {c['fn']} | {c['tn']} |"]
    t = report["transactions"]
    lines += ["", "## Skor risiko transaksi (terhadap kunci jawaban simulasi)", ""]
    if "skipped" in t:
        lines.append(f"Dilewati: {t['skipped']}")
    else:
        lines += ["| ambang | precision | recall | f1 | tp | fp | fn | tn |", "|---|---|---|---|---|---|---|---|"]
        for k in ("medium_atau_high", "hanya_high"):
            r = t[k]
            lines.append(f"| {k} | {r['precision']} | {r['recall']} | {r['f1']} | {r['tp']} | {r['fp']} | {r['fn']} | {r['tn']} |")
        if "recall_per_pola" in t:
            lines += ["", "Recall per pola: " + ", ".join(f"{k} = {v}" for k, v in t["recall_per_pola"].items())]
    lines += ["", "Catatan: data transaksi adalah simulasi, jadi angka ini mengukur seberapa baik aturan menangkap pola yang "
              "sengaja disisipkan, bukan performa pada transaksi nyata."]
    return "\n".join(lines) + "\n"


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--manual-labels", default=str(oci_config.local_path("silver", "labels", "review_sample.csv")),
                    help="CSV review yang sudah diisi (comment_id, label_manual)")
    ap.add_argument("--out-dir", default=str(oci_config.ROOT / "docs" / "testing"))
    args = ap.parse_args(argv)
    spark = get_spark("judol-model-evaluation")
    try:
        comments = eval_comments(spark, args.manual_labels)
    except Exception as exc:
        comments = {"skipped": str(exc).splitlines()[0]}
    try:
        tx = eval_transactions(spark)
    except Exception as exc:
        tx = {"skipped": str(exc).splitlines()[0]}
    report = {"evaluated_at": datetime.now().isoformat(timespec="seconds"), "comments": comments, "transactions": tx}
    out = Path(args.out_dir)
    out.mkdir(parents=True, exist_ok=True)
    (out / "evaluation_report.json").write_text(json.dumps(report, indent=2, ensure_ascii=False), encoding="utf-8")
    (out / "evaluation_report.md").write_text(to_markdown(report), encoding="utf-8")
    print(to_markdown(report))
    spark.stop()


if __name__ == "__main__":
    main()
