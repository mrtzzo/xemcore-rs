# Laporan perbaikan keandalan

Tidak ada build, check, test, atau clippy yang dijalankan. Yang lolos hanya `rustfmt`.
Semua tes baru maupun lama: TEST ADDED / EXISTING — NOT EXECUTED.

## FIXED — SOURCE UPDATED
| Defek terverifikasi | Akar masalah | Perubahan | File |
|---|---|---|---|
| Fill parsial hilang saat cancel | exec_qty dimajukan sebelum dibukukan | pakai apply_entry_update; pasang SL/TP | eng/live.rs |
| Fill parsial hilang pada order yang masih jalan | hanya menyalin exec_qty | dibukukan; konfirmasi gagal = UNKNOWN | eng/live.rs |
| Harga fill inkremental salah | memakai rata-rata kumulatif | (notional kumulatif - terbukukan) / sisa | eng/live.rs |
| Harga close parsial salah | sama | field close_applied_notional | eng/live.rs, xt.rs |
| Komisi dobel / dilabel exact | fee satu trade dipakai untuk sisa | sisa diestimasi | eng/live.rs, eng/recon.rs |
| Komisi BNB dianggap USDT | aset komisi diabaikan | diestimasi | eng/recon.rs |
| PnL dilabel exact padahal dihitung | realized tidak diteruskan ke settle | diteruskan hanya untuk satu eksekusi | eng/live.rs |
| Status PARTIALLY_FILLED menahan status terminal | cek akhiran "_FILLED" | daftar status terminal | eng/live.rs |
| Rata-rata basi menimpa yang baru | tidak cek urutan | diabaikan jika exec lebih kecil | eng/live.rs |
| Fill tanpa harga hilang | order dihapus | tetap UNKNOWN, ditandai PENDING | eng/live.rs |
| Close dilaporkan sukses walau DB gagal | hasil persist diabaikan | error dikembalikan, intent dipertahankan | eng/live.rs |
| Update SL/TP selalu sukses | hasil proteksi diabaikan | dikembalikan sebagai gagal | eng/live.rs |
| Order NEW/PARTIAL tidak pernah direkonsiliasi | hanya PENDING/UNKNOWN di-query | semua order terlacak di-query | eng/recon.rs |
| Pengurangan posisi eksternal tanpa akuntansi | qty ditimpa | dibukukan sebagai trade estimasi | eng/recon.rs |
| Snapshot basi menutup / mengadopsi posisi | operasi berjalan diabaikan | simbol busy/closing dilewati | eng/recon.rs |
| Lock engine ditahan saat request jaringan | history/funding di dalam lock | fetch tanpa lock | eng/recon.rs |
| Funding lama masuk posisi baru | tidak cek waktu | filter sebelum posisi dibuka | eng/recon.rs |
| Eksekusi dikenal dianggap tak dikenal | cid dibandingkan dengan order id | cocokkan exch_id / entry_order_id | eng/recon.rs |
| Record gagal serialisasi terhapus dari DB | filter_map(.ok()) | transaksi dibatalkan; NaN ditolak | eng/engine.rs |
| Event jurnal rusak dilewati | if let Ok | replay gagal (fail closed) | eng/engine.rs, store.rs |
| Angka rusak menjadi nol (posisi, saldo) | parse unwrap_or(0) | parser ketat | bn/rest.rs |
| Hedge mode saling menimpa | posisi per simbol | ditolak | bn/rest.rs |
| Harga NaN/Inf diproses | hanya cek <= 0 | cek is_finite | eng/execution.rs |
| Config rusak memakai default | hanya log | daemon berhenti (78) | app.rs |

## TEST ADDED — NOT EXECUTED (eng/tests.rs)
cancel_after_partial_fill_books_the_filled_quantity,
trade_after_missed_fill_prices_remainder_and_charges_commission_once,
non_finite_value_aborts_the_account_write, operator_kill_switch_survives_reload,
hedge_mode_and_malformed_positions_are_rejected.
Tes lama tidak dihapus atau dilemahkan.

## NOT IMPLEMENTED
- Event untuk strategi yang belum berjalan dibuang oleh route() lalu tetap di-ack (bisa hilang).
- Status persisted / delivered / processed belum dibedakan.
- Jurnal: ack gagal lalu prune bisa meninggalkan celah sehingga daemon menolak start.
- Eksekusi yang hilang hanya ditandai, tidak dibukukan dari trade history (termasuk SL/TP
  native yang menutup posisi: PnL diestimasi).
- Komisi, PnL, funding posisi yang sudah tertutup tidak direkonsiliasi. Mata uang komisi tidak disimpan.
- Komisi estimasi dari REST tidak dikoreksi saat event WS menyusul.
- Flip posisi eksternal hanya mengganti sisi, tanpa membukukan posisi lama.
- Proteksi lama dengan trigger berbeda tidak diganti (perlu desain cancel/replace; SL/TP ganda
  memblokir entry). cancel proteksi juga mengenai order tanpa client id (bisa order manual).
- Parser order/trade/income selain posisi dan saldo masih bisa menghasilkan nol.
- Submit yang dua kali NotFound masih dianggap ditolak.
- Retensi/checkpoint execution-ID, batas resource turunan subprocess, worker backtest terpisah.
- User stream tidak dimulai ulang setelah `api set`.
- Tes untuk saturasi antrean, contention mutex, resource limit, dan recovery berulang.

## Tidak diubah karena sudah benar
Pengecekan setgroups/setgid/setuid/setrlimit/seccomp dan fail closed sandbox (dicek lewat pencarian kode).

## Migrasi dan kompatibilitas
Tanpa migrasi database. `close_applied_notional` opsional. Versi lama mengabaikannya.
Perubahan perilaku ada di README.

## Belum terverifikasi
Kompilasi, seluruh tes, dan perilaku terhadap Binance. bt.rs, mkt.rs, sup.rs tidak diaudit penuh.
