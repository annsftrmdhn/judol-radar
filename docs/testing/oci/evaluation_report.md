# Laporan Evaluasi (2026-12-26T14:50:49)

## Klasifikasi komentar

Dilewati: tidak ada label manual maupun true_label; isi review_sample.csv dan pakai --manual-labels

## Skor risiko transaksi (terhadap kunci jawaban simulasi)

| ambang | precision | recall | f1 | tp | fp | fn | tn |
|---|---|---|---|---|---|---|---|
| medium_atau_high | 1.0 | 0.9854 | 0.9926 | 14781 | 0 | 219 | 485000 |
| hanya_high | 1.0 | 0.8736 | 0.9325 | 13104 | 0 | 1896 | 485000 |

Recall per pola: judol_forward = 0.98, judol_deposit = 0.986

Catatan: data transaksi adalah simulasi, jadi angka ini mengukur seberapa baik aturan menangkap pola yang sengaja disisipkan, bukan performa pada transaksi nyata.
