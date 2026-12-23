# Dokumentasi Dashboard (Metabase)

Dashboard membaca langsung dari PostgreSQL (tabel gold hasil `warehouse/load_gold_data.py`).
Semua query ada di `warehouse/analytical_queries.sql`; satu query untuk satu visual.

## Menyalakan

```bash
docker compose up -d            # metabase di port 3000
```

Buka `http://<IP-VM>:3000` (pastikan port 3000 dibuka di Security List OCI untuk IP kamu).

1. Buat akun admin Metabase (hanya tersimpan di volume lokal).
2. **Add a database** > PostgreSQL:
   - Host: `postgres` (dari dalam compose) atau `localhost`
   - Port: `5432`
   - Database: nilai `POSTGRES_DB` di `.env` (default `judol_radar`)
   - Username dan password: `POSTGRES_USER` dan `POSTGRES_PASSWORD` di `.env`
3. Klik **Sync database schema now** supaya tabel muncul.

## Visual yang dibuat (target MVP: 4 sampai 6 visual inti)

Buat tiap visual lewat **New > SQL query**, tempel query-nya, **Save**, lalu tambahkan ke satu dashboard
bernama "Judol Radar".

| # | Visual | Query | Tipe grafik | Pesan untuk penonton |
|---|---|---|---|---|
| 1 | Tren komentar judol per hari | Q1 | Line (x: date, y: judol_comments) | Spam naik atau turun dari waktu ke waktu |
| 2 | Jam paling rawan | Q2 | Bar (x: hour, y: judol_comments) | Spam dominan di jam tertentu |
| 3 | Kata kunci terbanyak | Q3 | Bar horizontal | Kata apa yang dipakai spammer |
| 4 | Video paling sering diserang | Q4 | Tabel | Video mana yang perlu moderasi |
| 5 | Distribusi level risiko transaksi | Q5 | Pie atau bar | Berapa transaksi berisiko tinggi |
| 6 | Rekening berisiko (penampung) | Q6 | Tabel | Rekening yang perlu diselidiki |

Visual tambahan jika waktu tersisa: Q7 (transaksi high per hari), Q8 (aturan paling sering terpicu),
Q9 (endpoint situs), Q10 (komentar berkeyakinan rendah untuk ditinjau manual).

## Untuk demo streaming

- Set **Auto-refresh** dashboard ke 1 menit (ikon jam di pojok kanan atas dashboard).
- Alur demo: jalankan `bash scripts/run_pipeline.sh --stage stream` (Kafka), lalu `clean`, `features`, `risk`,
  `load`; refresh dashboard dan tunjukkan angka bertambah. Detailnya ada di runbook demo tim.
- Panel "alert": pakai visual Q6 atau Q5 (jumlah transaksi `high`) sebagai angka yang berubah saat data baru masuk.

## Catatan

- Nama akun di komentar tidak ditampilkan (hanya `author_hash` di silver, dan tidak dimuat ke warehouse).
- Data transaksi dan log adalah simulasi; sertakan keterangan itu di judul dashboard atau catatan teks
  (Metabase: tambahkan kartu teks "Data transaksi dan log akses adalah simulasi").
- Ekspor screenshot dashboard ke `docs/screenshots/` sebagai bukti untuk laporan.
