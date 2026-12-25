"""Ambil komentar YouTube lewat YouTube Data API v3 (resmi, gratis dengan kuota harian).

Contoh:
    export YOUTUBE_API_KEY="isi_api_key_kamu"      # atau isi di .env
    python ingestion/youtube_collector.py --video-file ingestion/video_ids.txt --max-per-video 2000
    python ingestion/youtube_collector.py --trending --region ID --max-videos 30
    python ingestion/youtube_collector.py --synthetic 20000     # data sintetis untuk uji pipeline, tanpa API key

Keluaran (lapisan bronze): data/bronze/comments/dt=YYYY-MM-DD/comments_<waktu>.jsonl
Komentar yang sudah pernah diambil (comment_id sama) dilewati, jadi aman dijalankan
berulang setiap hari oleh Airflow. Kalau STORAGE_BACKEND=oci, file ikut diunggah ke Object Storage.

Kolom mengikuti Data Contract: comment_id, video_id, channel_id, published_at, text, like_count
(ditambah video_title, reply_count, author_hash, author_name, fetched_at, source, synthetic).
author_name hanya ada di bronze (untuk fitur gaya huruf) dan dibuang di silver.

Kuota: setahu saya commentThreads.list dan videos.list memakai 1 unit per panggilan dan kuota
harian default sekitar 10.000 unit. Cek angka pastinya di dokumentasi YouTube. Hindari search.list
(100 unit per panggilan).
"""
import argparse
import hashlib
import json
import os
import random
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import requests  # noqa: E402

from config import oci_config  # noqa: E402

API = "https://www.googleapis.com/youtube/v3"
QUOTA_REASONS = {"quotaExceeded", "dailyLimitExceeded"}


class QuotaExceeded(Exception):
    pass


def api_get(session, path, params, retries=4):
    """GET ke API. Return dict JSON, atau None kalau video tidak ada / komentar dimatikan."""
    for attempt in range(retries):
        try:
            r = session.get(f"{API}/{path}", params=params, timeout=30)
        except requests.RequestException:
            time.sleep(2 ** attempt)
            continue
        if r.status_code == 200:
            return r.json()
        reason = ""
        try:
            reason = r.json()["error"]["errors"][0]["reason"]
        except Exception:
            pass
        if r.status_code == 403 and reason in QUOTA_REASONS:
            raise QuotaExceeded(reason)
        if r.status_code == 403 and reason == "commentsDisabled":
            return None
        if r.status_code == 404:
            return None
        if r.status_code in (429, 500, 502, 503, 504) or reason == "rateLimitExceeded":
            time.sleep(2 ** attempt)
            continue
        raise RuntimeError(f"HTTP {r.status_code} ({reason}): {r.text[:200]}")
    raise RuntimeError(f"Gagal memanggil {path} setelah {retries} percobaan")


def trending_videos(session, key, region="ID", max_videos=30, category=None):
    """Daftar (video_id, judul) dari chart mostPopular. Biaya 1 unit per 50 video."""
    out, token = [], None
    while len(out) < max_videos:
        params = {"part": "snippet", "chart": "mostPopular", "regionCode": region,
                  "maxResults": min(50, max_videos - len(out)), "key": key}
        if category:
            params["videoCategoryId"] = category
        if token:
            params["pageToken"] = token
        data = api_get(session, "videos", params)
        if not data:
            break
        for item in data.get("items", []):
            out.append((item["id"], item["snippet"]["title"]))
        token = data.get("nextPageToken")
        if not token:
            break
    return out[:max_videos]


def video_title(session, key, video_id):
    data = api_get(session, "videos", {"part": "snippet", "id": video_id, "key": key})
    if data and data.get("items"):
        return data["items"][0]["snippet"]["title"]
    return ""


def anon(value, salt):
    return hashlib.sha256((salt + (value or "")).encode("utf-8")).hexdigest()[:16]


def to_record(video_id, title, snippet, comment_id, reply_count, salt, fetched_at, is_reply):
    author_channel = (snippet.get("authorChannelId") or {}).get("value", "")
    return {
        "comment_id": comment_id,
        "video_id": video_id,
        "channel_id": snippet.get("channelId", ""),  # channel pemilik video
        "published_at": snippet.get("publishedAt", ""),
        "text": snippet.get("textDisplay", ""),
        "like_count": snippet.get("likeCount", 0),
        "video_title": title,
        "reply_count": reply_count,
        "is_reply": is_reply,
        "author_hash": anon(author_channel, salt),
        "author_name": snippet.get("authorDisplayName", ""),  # hanya bronze, dibuang di silver
        "fetched_at": fetched_at,
        "source": "youtube",
        "synthetic": False,
    }


def fetch_video_comments(session, key, video_id, title, max_comments, salt, seen, replies=False):
    """Generator komentar satu video. Berhenti di max_comments komentar baru."""
    fetched_at = datetime.now(timezone.utc).isoformat(timespec="seconds")
    token, count = None, 0
    while count < max_comments:
        params = {"part": "snippet,replies" if replies else "snippet", "videoId": video_id,
                  "maxResults": 100, "order": "time", "textFormat": "plainText", "key": key}
        if token:
            params["pageToken"] = token
        data = api_get(session, "commentThreads", params)
        if not data:
            return
        for item in data.get("items", []):
            top = item["snippet"]["topLevelComment"]
            cid = top["id"]
            if cid not in seen:
                seen.add(cid)
                count += 1
                yield to_record(video_id, title, top["snippet"], cid,
                                item["snippet"].get("totalReplyCount", 0), salt, fetched_at, False)
            for rep in (item.get("replies") or {}).get("comments", []):
                if rep["id"] not in seen:
                    seen.add(rep["id"])
                    count += 1
                    yield to_record(video_id, title, rep["snippet"], rep["id"], 0, salt, fetched_at, True)
            if count >= max_comments:
                return
        token = data.get("nextPageToken")
        if not token:
            return


def load_seen(root_dir):
    seen = set()
    for f in Path(root_dir).rglob("*.jsonl"):
        with open(f, encoding="utf-8") as fh:
            for line in fh:
                try:
                    seen.add(json.loads(line)["comment_id"])
                except Exception:
                    continue
    return seen


def read_video_file(path):
    ids = []
    for line in Path(path).read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if line and not line.startswith("#"):
            ids.append(line.split()[0])
    return ids


# ---------------------------------------------------------------------------
# Mode --synthetic: komentar SINTETIS untuk menguji pipeline selagi menunggu API key.
# Bukan data utama laporan. Semua baris synthetic=True dan punya kolom true_label.
# Spam meniru ciri umum (huruf unik, leetspeak, huruf direnggangkan, emoji, ajakan klik link di profil);
# komentar normal ada yang memakai kata 'gacor' atau 'slot' dengan arti lain.
# ---------------------------------------------------------------------------
VIDEOS = [("vid_news_01", "Berita Terkini Hari Ini", "UC_news"), ("vid_music_02", "Lagu Hits Minggu Ini", "UC_music"),
          ("vid_podcast_03", "Podcast Obrolan Santai Eps 120", "UC_podcast"), ("vid_vlog_04", "Vlog Keliling Kota", "UC_vlog"),
          ("vid_game_05", "Gameplay Seru Malam Ini", "UC_game"), ("vid_tutorial_06", "Tutorial Excel Dasar", "UC_tutor"),
          ("vid_olahraga_07", "Highlight Pertandingan Semalam", "UC_sport"), ("vid_kuliner_08", "Wisata Kuliner Murah", "UC_food")]
NORMAL = [
    "videonya bagus banget, makasih ya kak", "lagunya enak, jadi nostalgia", "mantap bang, lanjut terus",
    "ini penjelasan paling jelas yang pernah saya tonton", "kapan upload lagi kak?", "pertama!",
    "editingnya rapi, suka banget", "setuju sama pendapat di menit 3", "semangat terus bikin konten",
    "baru nemu channel ini, langsung subscribe", "tempatnya di mana ya kak? mau coba", "sound nya jernih",
    "tutorialnya ngebantu banget buat tugas kuliah", "lucu banget bagian akhirnya wkwk",
    "tolong bahas topik yang lebih dalam lagi dong", "ga nyangka hasilnya sebagus ini", "keren, salam dari Semarang",
    "durasinya pas, ga bertele-tele", "thumbnail nya bikin penasaran", "udah nonton dari tadi pagi, ga bosen",
]
NORMAL_TRICKY = [
    "kontennya gacor banget kak, terus berkarya", "lagu ini gacor parah, repeat terus", "slot waktu tayangnya enak, pas jam makan",
    "jackpot banget nemu video ini", "bahasanya santai, ga bikin pusing kayak deposit tugas numpuk",
    "tolong dong bahas bahaya judi online, makin banyak korban", "judol itu merusak, jangan coba-coba ya guys",
    "pola belajarnya mantap, daftar isinya jelas", "link materinya ada di deskripsi ya, cek aja",
]
SPAM_BRANDS = ["GACOR", "MAXWIN", "CUAN", "SLOT", "RAJA", "TOTO", "SCATTER", "JACKPOT", "ZEUS", "OLYMPUS"]
SPAM_TEMPLATES = [
    "{b}{n} situs slot gacor hari ini, rtp live 98%, maxwin terus, daftar sekarang",
    "main di {b}{n} dijamin cuan, bonus new member 100%, deposit 10 ribu aja, wd cepat",
    "bocoran pola scatter {b}{n}, jp paus tiap hari, klik link di profil kami",
    "{b}{n} agen judi online terpercaya, link alternatif ada di bio, depo pulsa tanpa potongan",
    "udah menang jutaan di {b}{n}, gates of olympus lagi gacor, gabung yuk link di bio",
    "WD berapapun pasti dibayar! {b}{n} bandar terbaik, daftar lewat link di profil",
    "rtp slot hari ini naik, mahjong ways maxwin di {b}{n}, bonus deposit harian",
]
EMOJI = ["🔥", "💰", "🎰", "🚀", "✅", "🤑", "💎", "👉", "⭐"]
FIRST = ["Andi", "Budi", "Citra", "Dewi", "Eko", "Fitri", "Gilang", "Hana", "Indra", "Joko", "Kiki", "Lina",
         "Maya", "Nanda", "Oki", "Putri", "Rizal", "Sari", "Tono", "Umi", "Vina", "Wawan", "Yuni", "Zaki"]
LEET = {"a": "4", "e": "3", "i": "1", "o": "0", "s": "5"}


def style(text, kind):
    """Ubah huruf ASCII jadi huruf matematika Unicode (tebal / tebal sans)."""
    up, lo = {"bold": (0x1D400, 0x1D41A), "sans": (0x1D5D4, 0x1D5EE)}[kind]
    return "".join(chr(up + ord(c) - 65) if "A" <= c <= "Z" else chr(lo + ord(c) - 97) if "a" <= c <= "z" else c
                   for c in text)


def obfuscate(text, rng):
    mode = rng.random()
    if mode < 0.30:
        return style(text, rng.choice(["bold", "sans"]))
    if mode < 0.50:
        return "".join(LEET.get(c, c) if rng.random() < 0.6 else c for c in text.lower())
    if mode < 0.60:
        return " ".join(" ".join(w) if len(w) >= 4 and rng.random() < 0.3 else w for w in text.split())
    return text


def make_comment(i, rng, spam_ratio, start):
    vid, title, channel = rng.choice(VIDEOS)
    is_spam = rng.random() < spam_ratio
    ts = start + timedelta(seconds=rng.randint(0, 30 * 86400))
    if is_spam:
        brand, num = rng.choice(SPAM_BRANDS), rng.choice(["77", "88", "99", "4D", "168", "303"])
        text = obfuscate(rng.choice(SPAM_TEMPLATES).format(b=brand, n=num), rng)
        text = f"{rng.choice(EMOJI)}{rng.choice(EMOJI)} {text} {rng.choice(EMOJI)}{rng.choice(EMOJI)}"
        name = style(f"{brand}{num}", "bold") if rng.random() < 0.7 else f"{brand.title()}{num} Official"
    else:
        text = rng.choice(NORMAL_TRICKY if rng.random() < 0.06 else NORMAL)
        name = f"{rng.choice(FIRST)} {rng.choice(FIRST)}{rng.randint(1, 999)}"
    return {
        "comment_id": f"SYN{i:08d}", "video_id": vid, "channel_id": channel,
        "published_at": ts.isoformat(timespec="seconds"), "text": text,
        "like_count": rng.choice([0, 0, 0, 1, 2, 5]), "video_title": title, "reply_count": 0, "is_reply": False,
        "author_hash": hashlib.sha256(f"syn-{name}".encode()).hexdigest()[:16], "author_name": name,
        "fetched_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "source": "synthetic", "synthetic": True, "true_label": "judol" if is_spam else "bukan",
    }


def generate_synthetic(n, out_path, spam_ratio=0.25, seed=11):
    rng = random.Random(seed)
    start = datetime(2026, 11, 1, tzinfo=timezone.utc)
    out_path = Path(out_path)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    with open(out_path, "w", encoding="utf-8") as f:
        for i in range(n):
            f.write(json.dumps(make_comment(i, rng, spam_ratio, start), ensure_ascii=False) + "\n")
    return out_path


def main(argv=None):
    for stream in (sys.stdout, sys.stderr):  # judul video bisa berisi emoji; konsol Windows (cp1252) akan error tanpa ini
        if hasattr(stream, "reconfigure"):
            stream.reconfigure(encoding="utf-8", errors="replace")
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--video-ids", nargs="*", default=[], help="satu atau lebih video id")
    ap.add_argument("--video-file", help="file berisi video id, satu per baris")
    ap.add_argument("--trending", action="store_true", help="ambil video dari chart trending")
    ap.add_argument("--region", default="ID")
    ap.add_argument("--category", default=None, help="videoCategoryId untuk trending (opsional)")
    ap.add_argument("--max-videos", type=int, default=30)
    ap.add_argument("--max-per-video", type=int, default=1000)
    ap.add_argument("--replies", action="store_true", help="ikut ambil balasan (sampai 5 per thread)")
    ap.add_argument("--out-dir", default=None, help="default data/bronze/comments (untuk --synthetic: path file keluaran)")
    ap.add_argument("--api-key", default=os.environ.get("YOUTUBE_API_KEY"))
    ap.add_argument("--synthetic", type=int, default=0, metavar="N",
                    help="buat N komentar sintetis (tanpa API) di data/bronze/comments/synthetic/")
    args = ap.parse_args(argv)

    if args.synthetic:
        out = generate_synthetic(args.synthetic, args.out_dir or oci_config.local_path("bronze", "comments", "synthetic", "comments_synthetic.jsonl"))
        print(f"{args.synthetic:,} komentar sintetis -> {out}")
        return args.synthetic

    if not args.api_key:
        sys.exit("API key belum diset. Isi YOUTUBE_API_KEY di .env atau pakai --api-key")

    salt = os.environ.get("ANON_SALT", "judol-radar")
    base_dir = Path(args.out_dir) if args.out_dir else oci_config.local_path("bronze", "comments")
    base_dir.mkdir(parents=True, exist_ok=True)
    seen = load_seen(base_dir)
    session = requests.Session()

    videos = [(v, None) for v in args.video_ids]
    if args.video_file:
        videos += [(v, None) for v in read_video_file(args.video_file)]
    try:
        if args.trending:
            videos += trending_videos(session, args.api_key, args.region, args.max_videos, args.category)
    except QuotaExceeded:
        sys.exit("Kuota harian habis saat mengambil daftar trending.")
    if not videos:
        sys.exit("Tidak ada video. Pakai --video-ids, --video-file, atau --trending.")

    now = datetime.now()
    out_dir = base_dir / f"dt={now:%Y-%m-%d}"
    out_dir.mkdir(parents=True, exist_ok=True)
    out_path = out_dir / f"comments_{now:%Y%m%d_%H%M%S}.jsonl"
    total, stopped = 0, False
    with open(out_path, "w", encoding="utf-8") as out:
        for vid, title in videos:
            try:
                if title is None:
                    title = video_title(session, args.api_key, vid)
                n = 0
                try:
                    for rec in fetch_video_comments(session, args.api_key, vid, title,
                                                    args.max_per_video, salt, seen, args.replies):
                        out.write(json.dumps(rec, ensure_ascii=False) + "\n")
                        n += 1
                        total += 1
                finally:
                    out.flush()
                print(f"{vid}: {n} komentar baru | {title[:60]}")
            except QuotaExceeded:
                print(f"Kuota harian habis di video {vid}. Hasil sampai titik ini sudah tersimpan.")
                stopped = True
                break
    if total == 0:
        out_path.unlink()
        print("Tidak ada komentar baru.")
        return 0
    if not args.out_dir:
        uri = oci_config.publish(out_path, "bronze")
        if uri:
            print("Diunggah ke", uri)
    print(f"Selesai: {total} komentar -> {out_path}" + (" (berhenti karena kuota)" if stopped else ""))
    return total


if __name__ == "__main__":
    main()
