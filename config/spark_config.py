"""Konfigurasi SparkSession untuk semua job. Mode default: local[*] di dalam container app."""
import os

from config import oci_config

SPARK_VERSION = os.getenv("SPARK_VERSION", "3.5.1")
SCALA_VERSION = os.getenv("SCALA_VERSION", "2.12")
HADOOP_AWS_VERSION = os.getenv("HADOOP_AWS_VERSION", "3.3.4")  # pasangan Spark 3.5.x


def get_spark(app_name, with_kafka=False):
    from pyspark.sql import SparkSession

    builder = (
        SparkSession.builder.appName(app_name)
        .master(os.getenv("SPARK_MASTER", "local[*]"))
        .config("spark.sql.session.timeZone", "Asia/Jakarta")
        .config("spark.sql.shuffle.partitions", os.getenv("SPARK_SHUFFLE_PARTITIONS", "8"))
        .config("spark.driver.memory", os.getenv("SPARK_DRIVER_MEMORY", "2g"))
        .config("spark.ui.showConsoleProgress", "false")
    )
    packages = []
    if with_kafka:
        packages.append(f"org.apache.spark:spark-sql-kafka-0-10_{SCALA_VERSION}:{SPARK_VERSION}")
    if oci_config.is_oci():
        packages.append(f"org.apache.hadoop:hadoop-aws:{HADOOP_AWS_VERSION}")
        builder = (
            builder.config("spark.hadoop.fs.s3a.endpoint", oci_config.s3_endpoint())
            .config("spark.hadoop.fs.s3a.access.key", oci_config.OCI_ACCESS_KEY)
            .config("spark.hadoop.fs.s3a.secret.key", oci_config.OCI_SECRET_KEY)
            .config("spark.hadoop.fs.s3a.path.style.access", "true")
            .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "true")
            .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        )
    if packages:
        builder = builder.config("spark.jars.packages", ",".join(packages))
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def read_optional(spark, fmt, path, **options):
    """Baca path kalau ada, kalau tidak kembalikan None (misalnya folder stream belum terbentuk)."""
    try:
        reader = spark.read.format(fmt)
        for k, v in options.items():
            reader = reader.option(k, v)
        return reader.load(path)
    except Exception as exc:  # AnalysisException: path tidak ada, atau tidak ada file cocok
        if "Path does not exist" in str(exc) or "PATH_NOT_FOUND" in str(exc) or "UNABLE_TO_INFER_SCHEMA" in str(exc):
            return None
        raise
