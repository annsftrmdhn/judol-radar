"""Skor risiko transaksi (berbasis aturan, dapat dijelaskan) dengan Spark.

Aturan (bobot bisa diubah lewat konstanta di bawah):
  COLLECTOR_RECEIVER (+50): penerima adalah "rekening penampung", yaitu menerima setoran kecil
                            (<= 500 ribu) dari >= 50 pengirim berbeda dan >= 50% di jam 22.00-04.59.
  PASS_THROUGH       (+60): pengirim adalah rekening penampung dan nominalnya >= 1 juta
                            (penampung meneruskan dana ke pengumpul).
  NIGHT_SMALL        (+15): nominal kecil (<= 500 ribu) di jam 22.00-04.59.
  DEPOSIT_KEYWORD    (+10): deskripsi seperti "isi saldo", "dp", "deposit", "topup", "setoran" (sinyal lemah).
Skor = jumlah bobot (maks 100). Level: >= 60 high, >= 30 medium, selain itu low.

Keluaran (sesuai Data Contract): gold/transaction_risk (transaction_id, risk_score, risk_level,
rule_flags + kolom bantu) dan gold/risky_accounts (daftar rekening penampung).

    python analytics/transaction_risk_scoring.py
"""
import argparse
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pyspark.sql import functions as F  # noqa: E402

from config.oci_config import layer_path  # noqa: E402
from config.spark_config import get_spark  # noqa: E402

SMALL_MAX = 500_000
BIG_MIN = 1_000_000
MIN_SENDERS = 50
MIN_NIGHT_RATIO = 0.5
KEYWORDS = ["isi saldo", "dp", "deposit", "topup", "setoran"]
WEIGHTS = {"COLLECTOR_RECEIVER": 50, "PASS_THROUGH": 60, "NIGHT_SMALL": 15, "DEPOSIT_KEYWORD": 10}
HIGH, MEDIUM = 60, 30


def find_collectors(receiver_features, min_senders=MIN_SENDERS, min_night=MIN_NIGHT_RATIO):
    return receiver_features.filter(
        (F.col("small_in_unique_senders") >= min_senders) & (F.col("small_in_night_ratio") >= min_night))


def score_transactions(tx, collectors):
    col_ids = collectors.select(F.col("receiver_id").alias("c_id"), F.lit(True).alias("is_collector")).distinct()
    df = (tx.join(col_ids.withColumnRenamed("c_id", "recv_key").withColumnRenamed("is_collector", "recv_is_col"),
                  tx.receiver_id == F.col("recv_key"), "left")
          .join(col_ids.withColumnRenamed("c_id", "send_key").withColumnRenamed("is_collector", "send_is_col"),
                tx.sender_id == F.col("send_key"), "left"))
    c_recv = F.coalesce(F.col("recv_is_col"), F.lit(False))
    c_pass = F.coalesce(F.col("send_is_col"), F.lit(False)) & (F.col("amount") >= BIG_MIN)
    c_night = (F.col("is_small") == 1) & (F.col("is_night") == 1)
    c_kw = F.col("description").isin(KEYWORDS)
    rules = [("COLLECTOR_RECEIVER", c_recv), ("PASS_THROUGH", c_pass), ("NIGHT_SMALL", c_night), ("DEPOSIT_KEYWORD", c_kw)]

    score = sum(F.when(cond, F.lit(WEIGHTS[name])).otherwise(F.lit(0)) for name, cond in rules)
    flags = F.filter(F.array(*[F.when(cond, F.lit(name)) for name, cond in rules]), lambda x: x.isNotNull())
    df = (df.withColumn("risk_score", F.least(score, F.lit(100)).cast("int"))
          .withColumn("rule_flags", F.array_join(flags, "|"))
          .withColumn("risk_level", F.when(F.col("risk_score") >= HIGH, "high")
                      .when(F.col("risk_score") >= MEDIUM, "medium").otherwise("low")))
    return df.select("transaction_id", "timestamp", "date", "sender_id", "receiver_id", "amount", "description",
                     "risk_score", "risk_level", "rule_flags")


def risky_accounts(collectors, tx):
    forwarded = (tx.filter(F.col("amount") >= BIG_MIN).join(
        collectors.select(F.col("receiver_id").alias("sender_id")), "sender_id")
        .groupBy("sender_id").agg(F.sum("amount").alias("out_big_total")))
    return (collectors.join(forwarded, collectors.receiver_id == forwarded.sender_id, "left")
            .select("receiver_id", "small_in_count", "small_in_unique_senders", "small_in_night_ratio",
                    "small_in_total", "in_total", F.coalesce("out_big_total", F.lit(0)).alias("out_big_total")))


def main(argv=None):
    argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter).parse_args(argv)
    spark = get_spark("judol-transaction-risk")
    tx = spark.read.parquet(layer_path("silver", "transactions"))
    rf = spark.read.parquet(layer_path("silver", "receiver_features"))
    collectors = find_collectors(rf)

    scored = score_transactions(tx, collectors)
    scored.write.mode("overwrite").parquet(layer_path("gold", "transaction_risk"))
    risky_accounts(collectors, tx).write.mode("overwrite").parquet(layer_path("gold", "risky_accounts"))

    gold = spark.read.parquet(layer_path("gold", "transaction_risk"))
    print(f"gold/transaction_risk: {gold.count():,} baris")
    gold.groupBy("risk_level").count().orderBy("risk_level").show()
    print(f"rekening penampung terdeteksi: {collectors.count():,}")
    spark.stop()


if __name__ == "__main__":
    main()
