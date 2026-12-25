"""Ambil komentar dari video trending Indonesia untuk beberapa kategori sekaligus.

Membungkus youtube_collector.py: satu perintah menggantikan banyak perintah --category.
Komentar yang sudah pernah diambil dilewati, jadi aman dijalankan tiap hari (Airflow).

Contoh:
    python ingestion/collect_trending.py                              # kategori bawaan
    python ingestion/collect_trending.py --categories 25 24 --max-videos 20 --max-per-video 300

Kode kategori YouTube: 10 musik, 25 berita, 24 hiburan, 22 people & blogs, 17 olahraga, 23 komedi, 20 gaming.
Tidak semua kategori punya chart trending di semua negara; kategori yang gagal dilewati.
Berhenti sendiri kalau kuota harian habis.
"""
import argparse
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import youtube_collector  # noqa: E402

DEFAULT_CATEGORIES = ["25", "24", "22", "10", "17", "23", "20"]  # berita dulu: sering jadi sasaran spam


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--categories", nargs="*", default=DEFAULT_CATEGORIES)
    ap.add_argument("--region", default="ID")
    ap.add_argument("--max-videos", type=int, default=30)
    ap.add_argument("--max-per-video", type=int, default=500)
    args = ap.parse_args(argv)

    total, summary = 0, []
    for cat in args.categories:
        print(f"\n=== kategori {cat} ===", flush=True)
        try:
            n = youtube_collector.main(["--trending", "--region", args.region, "--category", cat,
                                        "--max-videos", str(args.max_videos),
                                        "--max-per-video", str(args.max_per_video)])
        except SystemExit as exc:  # collector memakai sys.exit untuk kuota habis / tidak ada video
            msg = str(exc.code or "")
            print(f"[kategori {cat}] berhenti: {msg}")
            summary.append((cat, 0, msg or "selesai"))
            if "kuota" in msg.lower():
                break
            continue
        except Exception as exc:  # kategori tidak didukung, jaringan, dll
            reason = " ".join(str(exc).split())
            reason = reason.split("{")[0].strip() + (" (" + reason.split('"message": "')[1].split('"')[0] + ")"
                                                      if '"message": "' in reason else "")
            print(f"[kategori {cat}] dilewati: {reason}")
            summary.append((cat, 0, "dilewati: " + reason[:90]))
            continue
        total += n or 0
        summary.append((cat, n or 0, "ok"))

    print("\nRingkasan:")
    for cat, n, note in summary:
        print(f"  kategori {cat}: {n:,} komentar baru ({note})")
    print(f"Total: {total:,} komentar baru")
    return total


if __name__ == "__main__":
    main()
