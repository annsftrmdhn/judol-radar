# Laporan Evaluasi (2026-12-26T13:55:13)

## Klasifikasi komentar

Dasar evaluasi: true_label data sintetis (BUKAN data asli) (n=5000)

| precision | recall | f1 | accuracy | tp | fp | fn | tn |
|---|---|---|---|---|---|---|---|
| 1.0 | 1.0 | 1.0 | 1.0 | 1267 | 0 | 0 | 3733 |

## Skor risiko transaksi (terhadap kunci jawaban simulasi)

| ambang | precision | recall | f1 | tp | fp | fn | tn |
|---|---|---|---|---|---|---|---|
| medium_atau_high | 1.0 | 0.896 | 0.9451 | 2688 | 0 | 312 | 97000 |
| hanya_high | 1.0 | 0.795 | 0.8858 | 2385 | 0 | 615 | 97000 |

Recall per pola: judol_forward = 0.9133, judol_deposit = 0.8941

Catatan: data transaksi adalah simulasi, jadi angka ini mengukur seberapa baik aturan menangkap pola yang sengaja disisipkan, bukan performa pada transaksi nyata.
