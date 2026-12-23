"""DAG Airflow harian untuk pipeline Judol Radar.

Alur:
  collect_youtube -> spark_cleaning -> feature_engineering -> validate_silver
      -> comment_classifier -> transaction_risk -> trend_analysis -> validate_gold
      -> model_evaluation -> load_warehouse

Setiap task memanggil scripts/run_pipeline.sh, jadi urutan dan perintahnya sama dengan saat
dijalankan manual. Pasang Airflow di VM (di luar docker-compose supaya ringan), misalnya:

    pip install "apache-airflow==2.9.3" --constraint \\
      "https://raw.githubusercontent.com/apache/airflow/constraints-2.9.3/constraints-3.11.txt"
    export AIRFLOW_HOME=~/airflow
    export PROJECT_DIR=/home/ubuntu/judol-radar     # lokasi repo
    export RUN_IN_DOCKER=1                          # jalankan skrip lewat container app
    mkdir -p $AIRFLOW_HOME/dags && ln -s $PROJECT_DIR/orchestration/airflow_dag.py $AIRFLOW_HOME/dags/
    airflow standalone

Kalau YOUTUBE_API_KEY belum diisi, task collect_youtube dilewati (tidak membuat DAG gagal).
Data transaksi dan log simulasi dibuat sekali di awal (run_pipeline.sh --stage generate), bukan tiap hari.
"""
import os
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

PROJECT_DIR = os.getenv("PROJECT_DIR", "/opt/judol-radar")
RUN = f"cd {PROJECT_DIR} && bash scripts/run_pipeline.sh --stage"

default_args = {
    "owner": "tim-judol-radar",
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="judol_radar_pipeline",
    description="Collect -> clean -> features -> classify/risk -> trends -> warehouse",
    default_args=default_args,
    start_date=datetime(2026, 12, 1),
    schedule="@daily",
    catchup=False,
    max_active_runs=1,
    tags=["judol-radar", "big-data"],
) as dag:
    collect = BashOperator(task_id="collect_youtube", bash_command=f"{RUN} collect")
    clean = BashOperator(task_id="spark_cleaning", bash_command=f"{RUN} clean")
    features = BashOperator(task_id="feature_engineering", bash_command=f"{RUN} features")
    validate_silver = BashOperator(task_id="validate_silver", bash_command=f"{RUN} validate_silver")
    classify = BashOperator(task_id="comment_classifier", bash_command=f"{RUN} classify")
    risk = BashOperator(task_id="transaction_risk", bash_command=f"{RUN} risk")
    trends = BashOperator(task_id="trend_analysis", bash_command=f"{RUN} trends")
    validate_gold = BashOperator(task_id="validate_gold", bash_command=f"{RUN} validate_gold")
    evaluate = BashOperator(task_id="model_evaluation", bash_command=f"{RUN} evaluate")
    load = BashOperator(task_id="load_warehouse", bash_command=f"{RUN} load")

    (collect >> clean >> features >> validate_silver >> classify >> risk >> trends
     >> validate_gold >> evaluate >> load)
