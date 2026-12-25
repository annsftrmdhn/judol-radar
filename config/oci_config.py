"""Konfigurasi penyimpanan data lake (bronze, silver, gold).

STORAGE_BACKEND=local : semua data di folder data/ (untuk laptop atau uji lokal).
STORAGE_BACKEND=oci   : OCI Object Storage lewat S3 Compatibility API
                        (endpoint https://<namespace>.compat.objectstorage.<region>.oraclecloud.com).

Cara membuat kunci akses OCI: Console > Profile > User settings > Customer secret keys.
Isi OCI_ACCESS_KEY dan OCI_SECRET_KEY dari sana. Satu konfigurasi ini dipakai oleh skrip Python
(boto3) dan oleh Spark (s3a), jadi pindah dari lokal ke OCI cukup mengganti isi .env.
"""
import os
from pathlib import Path

from config import env  # noqa: F401  (memuat .env)

ROOT = Path(__file__).resolve().parents[1]

STORAGE_BACKEND = os.getenv("STORAGE_BACKEND", "local").lower()
LOCAL_DATA_DIR = Path(os.getenv("LOCAL_DATA_DIR", ROOT / "data"))
LAYERS = ("bronze", "silver", "gold")

OCI_NAMESPACE = os.getenv("OCI_NAMESPACE", "")
OCI_REGION = os.getenv("OCI_REGION", "ap-singapore-1")
OCI_BUCKET = os.getenv("OCI_BUCKET", "judol-radar")
OCI_ACCESS_KEY = os.getenv("OCI_ACCESS_KEY", "")
OCI_SECRET_KEY = os.getenv("OCI_SECRET_KEY", "")


def is_oci():
    return STORAGE_BACKEND == "oci"


def s3_endpoint():
    return f"https://{OCI_NAMESPACE}.compat.objectstorage.{OCI_REGION}.oraclecloud.com"


def local_path(layer, *parts):
    """Path lokal (selalu), dipakai skrip Python yang menulis file."""
    assert layer in LAYERS, f"layer harus salah satu dari {LAYERS}"
    return LOCAL_DATA_DIR.joinpath(layer, *parts)


def layer_path(layer, *parts):
    """Path untuk Spark: s3a://bucket/... kalau OCI, path lokal kalau local."""
    assert layer in LAYERS, f"layer harus salah satu dari {LAYERS}"
    rel = "/".join((layer, *parts))
    return f"s3a://{OCI_BUCKET}/{rel}" if is_oci() else str(LOCAL_DATA_DIR / rel)


def get_s3_client():
    import boto3  # impor di sini supaya mode local tidak butuh boto3

    return boto3.client(
        "s3",
        endpoint_url=s3_endpoint(),
        region_name=OCI_REGION,
        aws_access_key_id=OCI_ACCESS_KEY,
        aws_secret_access_key=OCI_SECRET_KEY,
    )


def publish(local_file, layer):
    """Unggah file lokal di data/<layer>/... ke Object Storage kalau backend OCI. Mode local: tidak melakukan apa-apa."""
    if not is_oci():
        return None
    local_file = Path(local_file)
    key = f"{layer}/" + local_file.relative_to(LOCAL_DATA_DIR / layer).as_posix()
    get_s3_client().upload_file(str(local_file), OCI_BUCKET, key)
    return f"s3://{OCI_BUCKET}/{key}"


def sync_to_local(layer, prefix):
    """Unduh data/<layer>/<prefix>/ dari Object Storage ke folder lokal (dipakai loader warehouse)."""
    if not is_oci():
        return
    client = get_s3_client()
    paginator = client.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=OCI_BUCKET, Prefix=f"{layer}/{prefix}"):
        for obj in page.get("Contents", []):
            if obj["Key"].endswith("/"):
                continue
            dest = LOCAL_DATA_DIR / obj["Key"]
            dest.parent.mkdir(parents=True, exist_ok=True)
            client.download_file(OCI_BUCKET, obj["Key"], str(dest))
