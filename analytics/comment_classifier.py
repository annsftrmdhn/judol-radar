"""Klasifikasi komentar judol dengan Spark MLlib (TF-IDF + fitur numerik + Logistic Regression).

Masukan : silver/comment_features
Label   : label awal (weak label) dari aturan kata kunci di file ini, ditimpa label manual dari
          CSV review (kolom comment_id,label_manual) kalau ada.
Keluaran: gold/comments (Data Contract: comment_id, text_clean, predicted_label, confidence,
          model_version), gold/models/comment_classifier, docs/testing/comment_model_metrics.json

Alur kerja label:
    1) python analytics/comment_classifier.py --export-review 500
       -> data/silver/labels/review_sample.csv (isi kolom label_manual: judol atau bukan, bagi ke anggota)
    2) python analytics/comment_classifier.py --manual-labels data/silver/labels/review_sample.csv
    (tanpa --manual-labels model dilatih hanya dari label awal kata kunci)

Aturan kata kunci: skor >= 3 -> judol, 1 sampai < 3 -> review (dikeluarkan dari training),
< 1 -> bukan. Normalisasi: huruf unik (sudah NFKC di silver), leetspeak (g4c0r), dan teks
dirapatkan untuk huruf yang direnggangkan (g a c o r). Ubah bobot di dict KEYWORDS.

Catatan penting: label latih berasal dari aturan yang sama dengan sebagian fitur, jadi metrik
pada label awal cenderung terlalu bagus. Laporkan juga hasil pada sampel label manual
(model_evaluation.py --manual-labels ...).
"""
import argparse
import json
import re
import sys
from datetime import datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import pandas as pd  # noqa: E402
from pyspark.ml import Pipeline  # noqa: E402
from pyspark.ml.classification import LogisticRegression  # noqa: E402
from pyspark.ml.evaluation import BinaryClassificationEvaluator  # noqa: E402
from pyspark.ml.feature import HashingTF, IDF, RegexTokenizer, StandardScaler, VectorAssembler  # noqa: E402
from pyspark.ml.functions import vector_to_array  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402
from pyspark.sql import types as T  # noqa: E402

from config import oci_config  # noqa: E402
from config.oci_config import layer_path  # noqa: E402
from config.spark_config import get_spark  # noqa: E402

NUMERIC = ["has_url", "emoji_count", "author_style_flag", "text_length", "spaced_letter_ratio", "digit_ratio"]

# kata kunci -> bobot
KEYWORDS = {
    "gacor": 2, "maxwin": 3, "slot": 1.5, "rtp": 2, "scatter": 2, "jackpot": 1, "jp": 1, "togel": 3, "judi": 2,
    "judol": 0.5, "bandar": 1.5, "sbobet": 3, "bocoran": 1.5, "pola": 0.5, "pragmatic": 1.5, "olympus": 1.5,
    "zeus": 1, "mahjong ways": 2, "gates of olympus": 3, "depo": 1, "deposit": 1, "wd": 1, "withdraw": 1,
    "bonus": 1, "new member": 2, "link alternatif": 3, "link di bio": 2, "link di profil": 2, "klik link": 1.5,
    "daftar": 0.5, "agen": 1, "situs": 1, "terpercaya": 1, "cuan": 1, "paus": 1,
}
LEET = str.maketrans({"0": "o", "1": "i", "3": "e", "4": "a", "5": "s", "7": "t", "@": "a", "$": "s"})
HIGH, LOW = 3.0, 1.0
_PATTERNS = {k: re.compile(r"(?<![a-z])" + re.escape(k) + r"(?![a-z])") for k in KEYWORDS}


# nama situs judol: huruf diikuti angka khas (jarum77, berkah99, gelora4d); mention @nama dan URL dikecualikan
SITE = re.compile(r"(?<![@\w./=?-])[a-z]{3,}(?:4d|88|99|77|168|138|303)(?!\w)")


def keyword_score(text_clean, has_url, author_style_flag, emoji_count):
    """Skor judol dari kata kunci + sinyal tambahan. Return (skor, label, kata yang cocok)."""
    norm = text_clean or ""
    leet = norm.translate(LEET)
    squashed = re.sub(r"[^a-z0-9]", "", leet)
    matched, score = [], 0.0
    for kw, weight in KEYWORDS.items():
        flat = re.sub(r"[^a-z0-9]", "", kw)
        if _PATTERNS[kw].search(norm) or _PATTERNS[kw].search(leet):
            matched.append(kw)
            score += weight
        elif weight >= 1.5 and len(flat) >= 5 and flat in squashed:  # huruf direnggangkan: g a c o r
            matched.append(kw + "(renggang)")
            score += weight
    if SITE.search(norm):
        matched.append("nama_situs")
        score += HIGH
    if has_url:
        score += 1
        matched.append("url")
    if author_style_flag:
        score += 1
        matched.append("nama_huruf_unik")
    if (emoji_count or 0) >= 3:
        score += 0.5
        matched.append("banyak_emoji")
    label = "judol" if score >= HIGH else "review" if score >= LOW else "bukan"
    return float(score), label, "; ".join(matched)


weak_udf = F.udf(keyword_score, T.StructType([
    T.StructField("score", T.DoubleType()), T.StructField("weak_label", T.StringType()),
    T.StructField("matched", T.StringType())]))


def add_weak_labels(feats):
    w = weak_udf("text_clean", "has_url", "author_style_flag", "emoji_count")
    return feats.withColumn("weak", w).select("*", "weak.score", "weak.weak_label", "weak.matched").drop("weak")


def build_pipeline(num_features=1 << 14, weight_col=None):
    return Pipeline(stages=[
        RegexTokenizer(inputCol="text_clean", outputCol="tokens", pattern="[a-z0-9]+", gaps=False),
        HashingTF(inputCol="tokens", outputCol="tf", numFeatures=num_features),
        IDF(inputCol="tf", outputCol="tfidf"),
        VectorAssembler(inputCols=NUMERIC, outputCol="num_raw"),
        StandardScaler(inputCol="num_raw", outputCol="num_scaled", withMean=False, withStd=True),
        VectorAssembler(inputCols=["tfidf", "num_scaled"], outputCol="features"),
        LogisticRegression(featuresCol="features", labelCol="label", maxIter=50, regParam=0.01,
                           **({"weightCol": weight_col} if weight_col else {})),
    ])


def binary_metrics(pred_df):
    """Metrik kelas judol (label 1) dari kolom label dan prediction."""
    c = {r["k"]: r["n"] for r in pred_df.select(
        F.concat_ws("", F.col("label").cast("int"), F.col("prediction").cast("int")).alias("k")
    ).groupBy("k").agg(F.count("*").alias("n")).collect()}
    tp, fp, fn, tn = c.get("11", 0), c.get("01", 0), c.get("10", 0), c.get("00", 0)
    precision = tp / (tp + fp) if tp + fp else 0.0
    recall = tp / (tp + fn) if tp + fn else 0.0
    f1 = 2 * precision * recall / (precision + recall) if precision + recall else 0.0
    return {"tp": tp, "fp": fp, "fn": fn, "tn": tn, "accuracy": (tp + tn) / max(tp + fp + fn + tn, 1),
            "precision": precision, "recall": recall, "f1": f1}


def export_review(feats, n, out_dir, seed):
    """Sampel komentar untuk dilabeli manual: 40% zona review, 30% terdeteksi judol, 30% terdeteksi bukan."""
    pdf = add_weak_labels(feats).select("comment_id", "text_clean", "score", "weak_label", "matched").toPandas()
    parts = []
    for lab, frac in [("review", 0.4), ("judol", 0.3), ("bukan", 0.3)]:
        sub = pdf[pdf["weak_label"] == lab]
        parts.append(sub.sample(min(len(sub), int(n * frac)), random_state=seed))
    rev = pd.concat(parts).sample(frac=1, random_state=seed)
    rev["label_manual"] = ""
    out_dir.mkdir(parents=True, exist_ok=True)
    out = out_dir / "review_sample.csv"
    rev.to_csv(out, index=False)
    print(pdf["weak_label"].value_counts().to_string())
    print(f"\n{len(rev)} komentar -> {out}\nIsi kolom label_manual dengan judol atau bukan, lalu jalankan dengan --manual-labels {out}")


def external_features(spark, name):
    """Dataset berlabel dari bronze/external_labeled/<name>, diproses dengan cleaning dan fitur yang sama."""
    from processing.feature_engineering import comment_features
    from processing.spark_cleaning import clean_comments

    raw = spark.read.json(layer_path("bronze", "external_labeled", name))
    empty = F.lit(None).cast("string")
    feats = comment_features(clean_comments(raw.withColumn("video_id", empty).withColumn("published_at", empty)))
    labels = raw.select("comment_id", F.when(F.col("label") == "judol", 1.0).otherwise(0.0).alias("label"))
    # kunci = huruf saja, supaya spam yang hanya beda emoji/angka tidak terbagi ke train dan test sekaligus
    return feats.join(labels, "comment_id").withColumn("key", F.regexp_replace("text_clean", "[^a-z]", ""))


def train_external(spark, feats, args):
    """Latih dari dataset eksternal berlabel, lalu prediksi komentar kita (yang tidak ikut training)."""
    data = external_features(spark, args.external).cache()
    bucket = F.pmod(F.xxhash64("key", F.lit(args.seed)), F.lit(5))
    train, test = data.filter(bucket != 0), data.filter(bucket == 0)
    model = build_pipeline().fit(train)
    pred = model.transform(test)
    metrics = binary_metrics(pred)
    metrics["auc"] = BinaryClassificationEvaluator(labelCol="label", rawPredictionCol="rawPrediction").evaluate(pred)
    metrics.update(dataset=args.external, train_rows=train.count(), test_rows=test.count(),
                   evaluated_at=datetime.now().isoformat(timespec="seconds"),
                   note="Diuji pada bagian dataset eksternal, BUKAN pada komentar yang kita kumpulkan")
    print(json.dumps(metrics, indent=2))
    out = oci_config.ROOT / "docs" / "testing" / "comment_model_metrics_external.json"
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(metrics, indent=2), encoding="utf-8")
    save_model_and_gold(spark, model, feats, f"lr_tfidf_ext_{args.external}_{datetime.now():%Y%m%d}")
    gold = spark.read.parquet(layer_path("gold", "comments")).filter(F.col("predicted_label") == "judol")
    print(f"komentar kita yang diprediksi judol: {gold.count():,}. Contoh acak:")
    gold.orderBy(F.rand(args.seed)).select("confidence", "text_clean").show(20, 100)


def save_model_and_gold(spark, model, feats, version):
    model.write().overwrite().save(layer_path("gold", "models", "comment_classifier"))
    p1 = vector_to_array(F.col("probability"))[1]
    gold = (model.transform(feats)
            .select("comment_id", "video_id", "video_title", "channel_id", "published_at", "text_clean", "like_count",
                    F.when(F.col("prediction") == 1.0, "judol").otherwise("bukan").alias("predicted_label"),
                    F.round(F.greatest(p1, 1 - p1), 4).alias("confidence"),
                    F.lit(version).alias("model_version")))
    gold.write.mode("overwrite").parquet(layer_path("gold", "comments"))
    n = spark.read.parquet(layer_path("gold", "comments")).count()
    print(f"gold/comments: {n:,} baris, model_version={version}")


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--export-review", type=int, default=0, metavar="N", help="buat sampel N komentar untuk label manual lalu selesai")
    ap.add_argument("--manual-labels", default=None, help="CSV dengan kolom comment_id,label_manual (judol/bukan)")
    ap.add_argument("--metrics-out", default=str(oci_config.ROOT / "docs" / "testing" / "comment_model_metrics.json"))
    ap.add_argument("--external", default=None, metavar="NAMA", help="latih dari bronze/external_labeled/NAMA")
    ap.add_argument("--seed", type=int, default=42)
    args = ap.parse_args(argv)

    spark = get_spark("judol-comment-classifier")
    feats = spark.read.parquet(layer_path("silver", "comment_features"))
    labels_dir = oci_config.local_path("silver", "labels")
    if args.export_review:
        export_review(feats, args.export_review, labels_dir, args.seed)
        spark.stop()
        return

    if args.external:
        train_external(spark, feats, args)
        spark.stop()
        return

    data = add_weak_labels(feats)
    data = data.withColumn("final_label", F.col("weak_label"))
    n_manual = 0
    if args.manual_labels:
        m = pd.read_csv(args.manual_labels)
        m = m[m["label_manual"].isin(["judol", "bukan"])][["comment_id", "label_manual"]]
        n_manual = len(m)
        if n_manual:
            data = data.join(spark.createDataFrame(m), "comment_id", "left").withColumn(
                "final_label", F.coalesce(F.col("label_manual"), F.col("final_label"))).drop("label_manual")
    data = (data.filter(F.col("final_label").isin("judol", "bukan"))
            .withColumn("label", F.when(F.col("final_label") == "judol", 1.0).otherwise(0.0)))
    counts = {r["final_label"]: r["count"] for r in data.groupBy("final_label").count().collect()}
    if len(counts) < 2 or sum(counts.values()) < 50:
        sys.exit(f"Label terlalu sedikit atau hanya satu kelas: {counts}. Butuh minimal 50 komentar dari kedua kelas.")
    print(f"Label latih: {counts} (label manual dipakai: {n_manual})")

    train, test = data.randomSplit([0.8, 0.2], seed=args.seed)
    # kelas tidak seimbang: tiap kelas diberi total bobot yang sama saat training
    n_train = {r["label"]: r["count"] for r in train.groupBy("label").count().collect()}
    total = sum(n_train.values())
    weighted = train.withColumn("weight", F.when(F.col("label") == 1.0, total / (2 * n_train[1.0]))
                                .otherwise(total / (2 * n_train[0.0])))
    model = build_pipeline(weight_col="weight").fit(weighted)
    pred = model.transform(test)
    metrics = binary_metrics(pred)
    metrics["auc"] = BinaryClassificationEvaluator(labelCol="label", rawPredictionCol="rawPrediction").evaluate(pred)
    metrics.update(label_counts=counts, train_rows=train.count(), test_rows=test.count(), manual_labels_used=n_manual,
                   evaluated_at=datetime.now().isoformat(timespec="seconds"),
                   note="Label latih dari aturan kata kunci + review manual; lihat model_evaluation.py")
    print(json.dumps(metrics, indent=2))
    Path(args.metrics_out).parent.mkdir(parents=True, exist_ok=True)
    Path(args.metrics_out).write_text(json.dumps(metrics, indent=2), encoding="utf-8")

    save_model_and_gold(spark, model, feats, f"lr_tfidf_v1_{datetime.now():%Y%m%d}")
    spark.stop()


if __name__ == "__main__":
    main()
