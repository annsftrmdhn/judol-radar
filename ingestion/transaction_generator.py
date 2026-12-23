"""Generator transaksi SIMULASI dengan pola judi online (semua akun fiktif).

Data transaksi judol asli bersifat rahasia, jadi ini wajib ditulis sebagai simulasi di laporan.

Kolom mengikuti Data Contract:
  transaction_id, timestamp, amount, sender_id, receiver_id, description, channel
ditambah dua kolom kunci jawaban untuk evaluasi: is_suspicious, pattern.

Pola yang disisipkan:
  judol_deposit : pemain menyetor nominal kecil berulang ke BANYAK rekening penampung,
                  dominan tengah malam sampai subuh, penampung berganti-ganti per hari.
  judol_forward : rekening penampung meneruskan dana besar ke beberapa rekening pengumpul.
  normal        : transaksi biasa, termasuk merchant yang menerima banyak setoran kecil dari
                  banyak pengirim (hard negative, supaya aturan "banyak pengirim" saja tidak cukup).
Kolom description sengaja ambigu (kata seperti "tf" dan "topup" muncul di transaksi normal juga).

Contoh:
    python ingestion/transaction_generator.py --rows 2000000 --days 30
    python ingestion/transaction_generator.py --rows 5000 --days 3 --out data/sample/transactions_sample.csv
"""
import argparse
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402

from config import oci_config  # noqa: E402

COLUMNS = ["transaction_id", "timestamp", "amount", "sender_id", "receiver_id",
           "description", "channel", "is_suspicious", "pattern"]
NORMAL_HOUR_W = np.array([1, 1, 1, 1, 1, 2, 4, 7, 9, 9, 8, 8, 9, 8, 7, 7, 7, 8, 9, 9, 8, 6, 4, 2], float)
SUSP_HOUR_W = np.array([9, 9, 8, 7, 5, 3, 1, 1, 1, 1, 1, 1, 2, 2, 2, 2, 2, 3, 3, 4, 5, 6, 8, 9], float)
DEPOSIT_AMOUNTS = np.array([10_000, 20_000, 25_000, 50_000, 100_000, 150_000, 200_000, 500_000])
DEPOSIT_P = np.array([0.20, 0.15, 0.10, 0.25, 0.20, 0.04, 0.04, 0.02])

DESC_P2P = ["Bayar makan siang", "Uang kos bulan ini", "Patungan nonton", "Transfer uang jajan", "Bayar utang",
            "Beli pulsa", "Arisan", "Bayar listrik", "Kirim ke ibu", "tf", "topup"]
DESC_MERCHANT = ["Pembayaran QRIS", "Belanja warung", "Top up e-wallet", "Bayar ojek online",
                 "Belanja online", "Bayar parkir", "Beli kopi"]
DESC_DEPOSIT = np.array(["isi saldo", "dp", "tf", "topup", "setoran", "deposit", "bayar", "pinjam dulu", "patungan"])
DESC_DEPOSIT_P = np.array([0.20, 0.15, 0.20, 0.15, 0.10, 0.10, 0.05, 0.03, 0.02])
DESC_FORWARD = ["setoran", "tf", "pelunasan", "transfer dana", "pembayaran"]


def skewed_index(rng, size, n, mix=0.5):
    """Indeks dengan sebagian pengguna jauh lebih aktif (heavy user)."""
    uni = rng.integers(0, n, size)
    heavy = (rng.pareto(1.5, size) * (n / 40)).astype(np.int64) % n
    return np.where(rng.random(size) < mix, heavy, uni)


def seconds_of_day(rng, size, hour_w):
    h = rng.choice(24, size=size, p=hour_w / hour_w.sum())
    return h * 3600 + rng.integers(0, 3600, size)


def build_pools(rng, n_individuals, n_merchants, n_players, n_collectors, n_aggs):
    total = n_individuals + n_merchants + n_collectors + n_aggs
    ids = np.array([f"ACC{i:08d}" for i in rng.permutation(total) + 10_000_000])
    pools, pos = {}, 0
    for name, n in [("ind", n_individuals), ("mer", n_merchants), ("col", n_collectors), ("agg", n_aggs)]:
        pools[name] = ids[pos:pos + n]
        pos += n
    # pemain judol adalah sebagian nasabah biasa (mereka juga bertransaksi normal)
    pools["ply"] = rng.choice(pools["ind"], size=n_players, replace=False)
    return pools


def gen_day(rng, pools, day_start, n_rows, ratio):
    n_susp = int(round(n_rows * ratio))
    n_norm = n_rows - n_susp
    n_dep = int(n_susp * 0.9)
    n_fwd = n_susp - n_dep
    base = np.datetime64(day_start, "s")
    frames = []

    # --- normal ---
    ind, mer = pools["ind"], pools["mer"]
    s_idx = skewed_index(rng, n_norm, len(ind))
    is_mer = rng.random(n_norm) < 0.30
    r_ind = rng.integers(0, len(ind), n_norm)
    r_ind = np.where(r_ind == s_idx, (r_ind + 1) % len(ind), r_ind)
    r_mer = skewed_index(rng, n_norm, len(mer), mix=0.6)
    amount = np.where(is_mer,
                      np.round(rng.lognormal(np.log(35_000), 0.7, n_norm) / 500) * 500,
                      np.round(rng.lognormal(np.log(150_000), 1.1, n_norm) / 1000) * 1000)
    frames.append(pd.DataFrame({
        "sec": seconds_of_day(rng, n_norm, NORMAL_HOUR_W),
        "sender_id": ind[s_idx],
        "receiver_id": np.where(is_mer, mer[r_mer], ind[r_ind]),
        "amount": np.clip(amount, 1_000, 50_000_000),
        "description": np.where(is_mer, rng.choice(DESC_MERCHANT, n_norm), rng.choice(DESC_P2P, n_norm)),
        "channel": np.where(is_mer,
                            rng.choice(["qris", "ewallet", "mobile_banking"], n_norm, p=[0.5, 0.3, 0.2]),
                            rng.choice(["mobile_banking", "internet_banking", "ewallet", "atm"], n_norm,
                                       p=[0.55, 0.15, 0.2, 0.1])),
        "is_suspicious": 0, "pattern": "normal"}))

    # --- setoran judol: banyak pemain kecil -> banyak penampung (berganti per hari) ---
    active = rng.choice(pools["col"], size=max(5, int(len(pools["col"]) * 0.6)), replace=False)
    ply = pools["ply"]
    frames.append(pd.DataFrame({
        "sec": seconds_of_day(rng, n_dep, SUSP_HOUR_W),
        "sender_id": ply[skewed_index(rng, n_dep, len(ply), mix=0.4)],
        "receiver_id": active[rng.integers(0, len(active), n_dep)],
        "amount": rng.choice(DEPOSIT_AMOUNTS, n_dep, p=DEPOSIT_P).astype(float),
        "description": rng.choice(DESC_DEPOSIT, n_dep, p=DESC_DEPOSIT_P),
        "channel": rng.choice(["mobile_banking", "ewallet", "atm"], n_dep, p=[0.5, 0.4, 0.1]),
        "is_suspicious": 1, "pattern": "judol_deposit"}))

    # --- penampung meneruskan dana besar ke pengumpul ---
    if n_fwd:
        agg = pools["agg"]
        frames.append(pd.DataFrame({
            "sec": seconds_of_day(rng, n_fwd, SUSP_HOUR_W),
            "sender_id": active[rng.integers(0, len(active), n_fwd)],
            "receiver_id": agg[rng.integers(0, len(agg), n_fwd)],
            "amount": np.clip(np.round(rng.lognormal(np.log(15_000_000), 0.6, n_fwd) / 100_000) * 100_000,
                              1_000_000, 200_000_000),
            "description": rng.choice(DESC_FORWARD, n_fwd),
            "channel": "internet_banking", "is_suspicious": 1, "pattern": "judol_forward"}))

    df = pd.concat(frames, ignore_index=True).sort_values("sec", kind="stable").reset_index(drop=True)
    ts = (base + df["sec"].to_numpy().astype("timedelta64[s]")).astype("datetime64[s]")
    df["timestamp"] = pd.Series(ts).dt.strftime("%Y-%m-%d %H:%M:%S")
    df["amount"] = df["amount"].astype("int64")
    return df.drop(columns="sec")


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--rows", type=int, default=2_000_000)
    ap.add_argument("--days", type=int, default=30)
    ap.add_argument("--start-date", default="2026-11-01")
    ap.add_argument("--suspicious-ratio", type=float, default=0.03)
    ap.add_argument("--individuals", type=int, default=200_000)
    ap.add_argument("--merchants", type=int, default=2_000)
    ap.add_argument("--players", type=int, default=20_000)
    ap.add_argument("--collectors", type=int, default=300)
    ap.add_argument("--aggregators", type=int, default=20)
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--out", default=None, help="default data/bronze/transactions/transactions.csv")
    a = ap.parse_args()

    rng = np.random.default_rng(a.seed)
    # kalau baris sedikit, kecilkan populasi supaya pola tetap muncul
    scale = min(1.0, max(0.02, a.rows / 2_000_000))
    pools = build_pools(rng, max(500, int(a.individuals * scale)), max(50, int(a.merchants * scale)),
                        max(100, int(a.players * scale)), max(20, int(a.collectors * scale)),
                        max(5, int(a.aggregators * scale)))
    out = Path(a.out) if a.out else oci_config.local_path("bronze", "transactions", "transactions.csv")
    out.parent.mkdir(parents=True, exist_ok=True)

    per_day, extra = divmod(a.rows, a.days)
    start = pd.Timestamp(a.start_date).to_pydatetime()
    t0, counter, first, summary = time.time(), 0, True, {}
    for d in range(a.days):
        n = per_day + (1 if d < extra else 0)
        day = (start + pd.Timedelta(days=d)).replace(hour=0, minute=0, second=0)
        df = gen_day(rng, pools, day, n, a.suspicious_ratio)
        df.insert(0, "transaction_id", [f"TRX{counter + i:010d}" for i in range(len(df))])
        counter += len(df)
        df[COLUMNS].to_csv(out, mode="w" if first else "a", header=first, index=False)
        first = False
        for k, v in df["pattern"].value_counts().items():
            summary[k] = summary.get(k, 0) + int(v)
    print(f"{counter:,} baris -> {out} ({out.stat().st_size / 1e6:.0f} MB) dalam {time.time() - t0:.0f} detik")
    print("Komposisi pola:", summary)
    if not a.out:
        uri = oci_config.publish(out, "bronze")
        if uri:
            print("Diunggah ke", uri)


if __name__ == "__main__":
    main()
