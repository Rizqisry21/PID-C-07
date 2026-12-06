# Progres AquaGuard

**Gerbang saat ini** — Audit kepatuhan lokal selesai. Pengumpulan resmi NO-GO sampai bukti Git, akses dosen, video, refleksi, dan review visual selesai. [Matriks audit](COMPLIANCE.md)

| Fase | Status |
| --- | --- |
| 0 — Analisis dan audit | Disetujui sementara pada 26 Nov 2026. |
| 1 — W1 Proposal | Disetujui sementara. Review W3 mengonfirmasi keempat item, pemetaan 10/5/5 perangkat ke lima pompa, korelasi per detik UTC, backfill melalui MongoDB, dan tiga pemilik komponen sementara. |
| 2 — W3 Ingestion dan streaming | Disetujui. Uji regresi setelah integrasi W5 lulus. |
| 3 — W5 ETL, quality, warehouse, signature, dashboard | Keempat item lulus uji lokal. Siap untuk review. Lihat [panduan W5](W5.md). |
| 3.5 — Redesign dashboard | Implementasi lulus QA Chrome dan regresi W3/W5. Arah visual kemudian direvisi pada Phase 3.6. Lihat [galeri 3.5](dashboard-review/README.md#final-polish). |
| 3.6 — Redesign berbasis TeamHub | Lima tampilan direvisi dengan dua putaran inspeksi dan perbaikan Overview. [Perbandingan visual](dashboard-review/README.md#phase-36-reference-driven-redesign) menunggu persetujuan. |
| 4 — W6 Integrasi dan penyerahan | Audit teknis lokal disetujui. Finalisasi menunggu persetujuan visual, video, serta kontribusi individu. |
| 5 — Bonus | Suite unit dan integrasi otomatis tersedia. Penilaian bonus mengikuti keputusan dosen. |

## Checklist rubrik final

| Rubrik | Poin | Bukti dan status |
| --- | ---: | --- |
| W1 | 7 | Empat item tersedia dalam [proposal](proposal-w1.md). Diagram, inventaris/skema, tiga peran sementara, dan deklarasi Varian B diperiksa. Waktu penyerahan dinilai dosen. |
| W3 | 8 | Ketiga item lulus uji Compose lokal. Publisher → MQTT → Kafka, window Spark 1/10 menit, dan arsip MongoDB dicocokkan pada run yang sama. |
| W5 | 10 | Keempat item lulus uji Compose lokal. DAG Pandas terjadwal, star schema tujuh hari, dashboard live/historis, dan signature diuji. |
| Core stack | 25 | Compose terisolasi lulus dari folder dan volume baru. Lima pompa, 20 perangkat @1 Hz, tujuh hari backfill, lima injeksi kualitas, dan seluruh layanan inti berfungsi. |
| Signature | 10 | P02 dan P04 terdeteksi sebelum trip pada live dan historis. Warehouse menjawab peringkat downtime/alarm dan availability per pompa-hari. Kualitas sensor dilaporkan terpisah, dengan event stuck dan flag ambigu diaudit. |
| Reprodusibilitas | 5 | Instalasi lokal terisolasi dan restart teruji. Eksekusi pada komputer dosen masih perlu diperiksa. |
| Laporan | 10 | [Laporan](../laporan.md) berisi arsitektur, skema pesan, star schema, hasil kualitas/signature, temuan kuantitatif, dan pengungkapan AI. |
| Presentasi/demo | 10 | [Slide](../slides.pdf) dan [naskah demo](DEMO.md) tersedia. Tim merekam video ≤5 menit dan berlatih demo end-to-end. |
| Individu | 15 | Tiga template tersedia. Nama/NIM, refleksi, bukti commit aktual, dan tanya jawab menunggu masing-masing anggota. |

Cakupan artefak dan uji lokal mencakup kriteria berbobot **70/100** (progres 25, core 25, signature 10, laporan 10). Ini perkiraan cakupan, dengan ketepatan milestone, kualitas demo, kontribusi individu, dan eksekusi pada komputer dosen dinilai terpisah.

## Audit dan bukti

| Pemeriksaan | Hasil |
| --- | --- |
| Audit awal 18 Nov 2026 | Windows x64, VS Code 1.145.1, Git 2.53.0, Node 24.11.0. `docker version` dan `docker info` dalam mode audit terotorisasi mengonfirmasi Docker Desktop 4.69.0, Engine 29.4.0 Linux/amd64, 16 CPU logis, dan 7,4 GiB RAM tersedia untuk engine. PowerShell default dibatasi untuk named pipe Docker dan WSL. |
| Pemeriksaan ulang 26 Nov 2026 | Compose 5.1.1 dan `docker compose -f - config --quiet` lulus pada konfigurasi audit minimal dari stdin. Endpoint `dockerDesktopLinuxEngine` tidak ditemukan melalui percobaan read-only terotorisasi. Disk C: tersisa sekitar 6,2 GiB. Python host tidak terdeteksi di PATH. |
| Pemeriksaan statis W1 26 Nov 2026 | Skrip Node melalui stdin memeriksa empat item W1, inventaris 20 perangkat, hitungan 12.096.000 sampel dasar, 12 tautan lokal, dan SHA-256 ketiga sumber resmi terhadap audit awal. Pemeriksa kata kunci skema menguji 21 kasus, dengan 9 diterima dan 12 ditolak sesuai harapan. |
| Workspace | Git root satu direktori di atas workspace. Materi course dan `.vscode/` sudah ada sebelum fase ini. `docs/` menampung proposal dan tracker. `src/contracts/` menampung skema. Tambahkan direktori komponen saat implementasinya dimulai. |
| Lingkungan W3 26 Nov 2026 | Docker Engine 29.4.0 Linux/amd64, Compose 5.1.1. Lima image dengan digest terkunci berhasil diunduh setelah ruang disk ditambah. `docker compose config --quiet`, build, dan `up -d --no-build --wait` lulus. Enam proses healthy dan `kafka-init` keluar dengan kode 0. |
| Kafka dan MongoDB | `docker compose run --rm --no-deps checkpoint --full-ten-minute --backfill-run w3-backfill-check` lulus pada run `live-1795711029-42`. Header MQTT dan 20 payload cocok dengan arsip byte-for-byte. Menit 16.49 UTC memuat 60 sampel unik untuk masing-masing 20 perangkat dan 1.204 pengiriman mentah. |
| Spark dan quality | Pada batch 158, rata-rata, maksimum, nilai terakhir, dan cakupan cocok dengan perhitungan dari data MongoDB untuk lima pompa dan total stasiun pada window 60 detik dan window lengkap 600 detik. Jumlah flag live adalah 54 missing, 52 duplikat, 65 spike, 92 out-of-order, dan 38 terlalu terlambat. Dua kategori keterlambatan dapat tumpang tindih. Window dry-run mempertahankan arus rata-rata 13,459 A dari 59 sampel valid. Tekanan rendah kavitasi tetap lolos validasi fisik. |
| Simulator dan raw backfill | Seed 42 menghasilkan korelasi debit–arus 0,983 dan debit–tekanan hisap −0,984 pada uji model. Backfill 300 detik memuat 6.011 pengiriman (6.000 sampel unik), termasuk masing-masing 45 rekaman motor `DOWN` tak terencana pada P02 dan P04. Retry mempertahankan 6.011 dokumen. |
| Restart dan verifikasi | Spark melanjutkan run yang sama setelah consumer dibuat ulang. Perbandingan window terbuka sempat gagal karena arsip tertinggal empat detik. Setelah verifier membaca offset snapshot yang sama, uji jeda ulang raw writer lulus pada batch 178. Checkpoint dan keluaran W3 tersimpan dalam volume Spark dengan sink SQLite. |

## Bukti W5 — 27 Nov 2026

| Pemeriksaan | Hasil |
| --- | --- |
| Backfill dan master | `simulator backfill --packed` menghasilkan 12.096.000 sampel kanonik dan 12.144.182 pengiriman untuk 19–25 Nov UTC. Payload terkompresi 311,9 MiB. Retry arsip mengenali run yang sama. MySQL menyediakan lima pompa, 20 perangkat, dan sembilan parameter deteksi. Inisialisasi ulang pada penyimpanan uji kosong memverifikasi lima pompa, 20 perangkat, dan view availability kosong melalui akun baca. |
| Airflow dan idempotensi | Run terjadwal `scheduled__2026-11-25T00:05:00+00:00` sukses. Run `w5-calibrated-7` memuat tujuh tanggal dengan 840 fakta pompa-jam. `w5-calibrated-retry` memuat ulang 20 Nov dan mempertahankan SHA-256 semua fakta, audit, dan state harian (`efccefe65e14…`). Health check memakai heartbeat scheduler atau task agar tetap valid selama ETL. |
| Signature dan kalibrasi | `verify_w5` lulus. P02 turun dari median 50,39 A menjadi 13,51 A dengan median debit 1,56 m³/jam. Saat kavitasi P04, tekanan hisap maksimum 0,371 bar dan simpangan baku debit 28,06 m³/jam. Historis memberi 238 dtk peringatan P02 dan 856 dtk P04. Live memberi 118 dtk dan 105 dtk. Replay batch dengan batas live menghasilkan waktu alarm yang sama. Setelah membatasi simpangan baku pada sampel hisap rendah, dry-run tidak memicu alarm kavitasi tambahan pada run uji. |
| Availability dan dashboard | 35 baris pompa-hari cocok dengan rumus dari hitungan detik. P02 95,83% pada 20 Nov, P04 91,67% pada 22 Nov, dan 30 menit penghentian terencana P05 keluar dari penyebut. Browser menguji pembaruan live, dua alarm historis, peringkat, grafik, 35 baris, dan lebar 390 px. |
| Data quality | Missing 47.965, duplikat 48.182, spike 47.794, dan late 71.994 masing-masing cocok seluruhnya dengan manifest. Dari 31.770 pengiriman stuck, 10.052 cocok dan satu flag tambahan tidak cocok dengan manifest. Hitungan per pengiriman mencakup sampel awal yang belum mencapai waktu konfirmasi 30 dtk. ETL memulihkan 35.916 pengiriman lewat batas live. |
| Regresi W3 | `checkpoint --run-id live-1795713638-42 --backfill-run w3-backfill-check` lulus. Dua ukuran window cocok dengan MongoDB, 20 payload Kafka cocok persis, dan setiap perangkat menghasilkan 60 sampel unik pada menit 17.22 UTC. Output live tetap di SQLite agar metrik, offset, dan state satu transaksi. |

## Bukti Phase 3.5 — 27 Nov 2026

- Dashboard Flask dibangun ulang lewat Compose. Chrome menguji lima tampilan pada lebar 1.440, 1.280, 768, dan 390 px. Tangkapan layar awal dan hasil revisi tersedia di [catatan review](dashboard-review/README.md).
- Navigasi, fokus keyboard saat refresh, filter tren, pompa, alarm, dan dataset, serta status loading, stale, gagal, dan pulih lulus pada dashboard lokal. Browser tidak meminta aset pihak ketiga.
- `checkpoint --full-ten-minute --backfill-run w3-backfill-check` lulus dengan 20 payload cocok dan window 600 detik. `verify_w5` lulus dengan 840 fakta pompa-jam dan dua signature yang cocok dengan hasil replay.
- Pada penyempurnaan akhir, Chrome menguji ulang 20 kombinasi tampilan dan lebar, termasuk tooltip pointer dan keyboard, cakupan window, filter, dan pemulihan setelah API gagal. Kolom tekanan buang dan suhu motor di overview desktop cocok dengan payload live. Setelah inspeksi awal, tabel pompa mobile diberi petunjuk scroll. Sepuluh tangkapan layar final tersedia di galeri.
- Regresi penyempurnaan melalui `checkpoint --backfill-run w3-backfill-check` mencocokkan 20 payload Kafka dan kedua ukuran window. `verify_w5` kembali lulus dengan 840 fakta dan dua alarm replay.

Pengungkapan AI untuk `laporan.md` — OpenAI Codex membantu analisis Phase 0/W1, implementasi dan pengujian pipeline W3, serta ETL, aturan signature, warehouse, dashboard, dan validasi W5. Pada Phase 3.5 Codex membantu redesign frontend dan QA visual.

## Bukti Phase 3.6 — 27 Nov 2026

- Layout 12 kolom menggabungkan status, debit terbaru, availability, dan alarm aktif di station rail. Empat layar lain memakai tabel armada, timeline, peringkat downtime, dan perbandingan flag sesuai datanya. Backend dan kontrak API digunakan kembali.
- Overview diperiksa dalam tiga render pada desktop dan mobile, dengan tablet saat putaran desain. Dua putaran mengubah susunan rail, keterbacaan waktu/coverage, status alarm, dan kepadatan di mobile. OpenAI Codex membantu implementasi serta QA.
- Chrome lulus 35 kombinasi lima tampilan × tujuh lebar (320–1440 px). Pengujian mencakup tooltip pointer/keyboard, filter, fokus saat pembaruan live, loading, stale, dan pemulihan API. Dua puluh PNG sebelum/sesudah diverifikasi. Tabel peringkat dipadatkan setelah ditemukan overflow 1 px pada 1024 px.
- `checkpoint --full-ten-minute --backfill-run w3-backfill-check` lulus pada batch 418. Uji mencocokkan 20 payload Kafka, 60 event per perangkat, dan enam target Spark per window, termasuk window lengkap 600 detik.
- `verify_w5` lulus pada `live-1795766595-42`, dengan 840 fakta jam, 35 baris pompa-hari, dan dua alarm yang waktu event-nya cocok dengan replay. P02 memberi 118 detik peringatan, P04 106 detik.
- Dashboard Phase 3.6 dijalankan di port lokal 8088. ID delapan container pipeline sama sebelum dan sesudah deployment. Setelah stack uji dihentikan, API utama mengembalikan lima pompa live dan 35 baris pompa-hari.

## Bukti integrasi W6 — 27 Nov 2026

| Pemeriksaan | Hasil aktual |
| --- | --- |
| Deployment bersih | Salinan sumber terpilih di `runtime/w6-clean`, project Compose `aquaguard-final`, volume baru, dashboard 8089. `config --quiet`, build, dan `up -d --no-build --wait` lulus. Sepuluh layanan sehat, `kafka-init` keluar 0. Saat rebuild, port default 8088 bertabrakan dengan stack awal. Menetapkan `DASHBOARD_PORT=8089` memulihkan dashboard audit. Stack awal tetap berjalan. |
| Arsip dan audit kualitas | Backfill UTC 20–26 Nov dengan seed 42 dan `--packed` menulis 12.144.182 pengiriman dalam 119 dtk, 311,9 MiB payload. Audit ekspansi penuh mencocokkan 12.096.000 sampel kanonik dan metadata arsip. Retry dengan direktori manifest baru memulihkan 247.705 baris byte-per-byte. Arsip raw W3 pendek mempertahankan 6.011 dokumen saat dimuat ulang. |
| Stuck | Audit per episode pada arsip W5 menemukan kenaikan 667 → 706 dari 706 episode berdurasi 45 dtk, tanpa perubahan ambang. Celah kanal pasangan tak lagi me-reset waktu tahan. Konfirmasi 27–29 dtk sejak awal tag (median 29). Warehouse W6 melaporkan 11.311 cocok dari 31.770 tag. Satu flag tambahan tepat setelah injeksi P04-PT2 masih ambigu karena tekanan terbulatkan belum berubah. |
| Airflow dan warehouse | Task `load` terjadwal sukses untuk 26 Nov (120 fakta). `w6-audited-seven` menghasilkan 840 fakta dan 35 baris pompa-hari. `w6-audited-retry` pada 21 Nov mempertahankan SHA-256 fakta, audit, dan state `55da7fb77a2f…`. |
| W3 | `checkpoint --full-ten-minute --backfill-run w3-backfill-check` lulus untuk `live-1795765365-42` setelah restart. Batch 206 mencocokkan 20 payload, 60 event unik per perangkat dan 1.206 pengiriman arsip pada 07.58 UTC. Keenam target cocok pada window 1 menit dan window lengkap 600 detik. |
| W5 | `verify_w5` lulus. Run yang sama memberi 118/106 dtk peringatan P02/P04 sebelum trip. Replay membuka tepat dua alarm pada event time yang sama. Pemeriksaan mengonfirmasi rumus serta cakupan 35 baris, dan 1.800 dtk rencana P05 keluar dari penyebut. Fixture tambahan mengonfirmasi ambang suhu dan tekanan buang membuka dan menutup alarm, dengan spike tak fisik tersaring. |
| SQLite dan restart | 110 transaksi baca read-only selama restart Spark dan raw writer. Snapshot konsisten dalam transaksi, dua alarm tetap, batch 119 → 127, dan offset ketiga partisi maju tanpa regresi. Mode WAL dan `PRAGMA integrity_check` lulus sebelum dan sesudah. |
| Restart penyimpanan/API | MongoDB, MySQL, Airflow, dan dashboard kembali healthy setelah restart. Hash warehouse tetap sama dan `verify_w5` kembali lulus melalui koneksi dashboard. |
| Dashboard | Chrome lulus 20 kombinasi (lima tampilan × 1.440, 1.280, 768, 390 px), tooltip pointer/keyboard, refresh tanpa kehilangan fokus, filter riwayat/alarm, dan pemulihan API live/historis. Status loading, stale, dan unavailable terlihat. Angka tekanan buang dan suhu cocok dengan payload. Nol request eksternal. |
| Konsumsi dan kompatibilitas | Docker Linux/amd64, Engine 29.4.0, Compose 5.1.1. Satu snapshot saat ETL aktif menunjukkan Airflow 548 MiB/1 GiB, Spark 642 MiB/1,5 GiB, MySQL 446 MiB/640 MiB, MongoDB 412 MiB/640 MiB. `pip check` lulus pada Airflow, dashboard, dan bridge. |
| Berkas penyerahan | Validasi 40 berkas memeriksa kelengkapan, tautan lokal, sintaks Python/JS, JSON, kecocokan sumber dengan folder uji, dan pola private key. `.env`, cache, volume, dan log lokal berada di luar daftar penyerahan. Kelima halaman PDF dirender dan diperiksa secara visual. |

## Bukti Phase 5 — 27 Nov 2026

- `py -3.12 tests/run.py unit` dan Python 3.14 lulus tujuh tes dalam sekitar 0,1 detik. Tes memeriksa envelope dan routing, identitas event/pengiriman, kasus dirty, determinisme simulator, serta aturan dan siklus alarm. Kontrol negatif menghasilkan 11 kegagalan yang diharapkan saat validasi envelope dilewati dalam proses tes.
- `py -3.12 tests/run.py integration` lulus pada Docker Compose 5.1.1. Inspeksi menemukan tujuh volume bernama milik project uji, volume anonim terpisah dari demo, dan nol port host atau bind mount tulis. Backfill menghasilkan 12.144.182 pengiriman dalam 98 detik. Kedua task Airflow berhasil, dengan 840 fakta jam dan SHA-256 warehouse yang tetap `55da7fb77a2f…` setelah retry tanggal 21 Nov UTC.
- Host sempat terjeda sekitar 27 menit. Airflow melanjutkan pemrosesan, lalu simulator khusus uji direstart agar event time kembali selaras dengan broker. Sepuluh ID container stack demo tetap sama. Telemetri demo teramati stale setelah jeda host, sehingga demo perlu run baru sebelum direkam.
- W3 mencocokkan 20 payload Kafka, 60 sampel unik per perangkat, 6.011 pengiriman raw dari skenario pendek, dan enam target Spark per ukuran window. Window 10 menit berisi 304 detik yang sudah teramati. W5 memeriksa kualitas, 35 baris pompa-hari, dan dua alarm replay yang cocok pada run `live-1795770226-42`. Lead time P02/P04 adalah 118/106 detik. Suite menghentikan layanan uji dan menyimpan volume.
- Registry skema dipertimbangkan untuk kompatibilitas antarversi. Saat ini kontrak tunggal v1 sudah dicakup suite dan penambahan layanan terpisah belum memberi nilai operasional untuk skenario uji. Bonus difokuskan pada pengujian pipeline.

## Audit kepatuhan akhir — 27 Nov 2026

- Brief BRONE disalin byte-per-byte. Satu anggota mengumpulkan tepat satu URL GitHub melalui Online text. ID kelompok, repo tim, dan akses dosen belum terverifikasi. `git ls-files -- .` dan `git log -- .` tidak berisi bukti AquaGuard di repo induk.
- `py -3.12 tests/run.py unit` lulus 7 tes. `docker compose config --quiet` dan `node --check src/aquaguard/static/control.js` lulus. Audit baca MongoDB mencocokkan 2.402 pengiriman awal dengan simulator dari 169 chunk dan 12.144.182 pengiriman. Query master mengonfirmasi 10/5/5 perangkat pada lima pompa dan sembilan ambang.
- `docker compose restart simulator` memulihkan telemetri stale pada run `live-1795770978-42` tanpa menghapus data. W3 mencocokkan 20 payload Kafka, 60 sampel per perangkat, 6.011 pengiriman backfill pendek, dan enam target agregasi. Window 10 menit memuat 222 detik yang telah teramati. Bukti window 600 detik tetap di W6/3.6.
- `verify_w5.verify_data("w5-history")` lulus pada run baru, dengan umur pembacaan 16 detik, 840 fakta jam, dan dua alarm yang cocok dengan replay. Stack demo masih memajang dataset kalibrasi 19–25 Nov dan 10.052 match stuck lama. Angka laporan dan slide berasal dari build terisolasi W6/Phase 5 dengan 11.311 match. Generate ulang riwayat dari sumber final saat menyiapkan clone demo agar angka sesuai dengan laporan.
- Chrome menguji ulang 10 kombinasi desktop/mobile pada lima tampilan, termasuk filter, tooltip keyboard, live refresh, fokus, stale, dan pemulihan API. Deck lima halaman memakai tangkapan layar Phase 3.6 dan sudah dirender serta diperiksa. Status visual menunggu review tim.
- Pemeriksaan kandidat Git memvalidasi tautan lokal, sintaks Python, JSON, pencarian pola kredensial, dan hash gambar/PDF. Dua PNG baseline riwayat identik dengan gambar Phase 3.5. Galeri memakai salinan kanonik dan `.gitignore` mengecualikan duplikat serta pengaturan editor lokal. Docker Engine tidak aktif saat cek terakhir, sesudah regresi di atas selesai.
- OpenAI Codex membantu audit, pembaruan dokumentasi dan slide, serta uji ulang. Matriks merinci bukti teknis, kepemilikan yang belum terbukti, dan tugas penyerahan. [Audit](COMPLIANCE.md)

## Phase 6.1 ? 28 Nov 2026

- Salinan mandiri `AquaGuard/` dibuat di luar repo induk dari folder lengkap `Project Akhir PID/`. Folder `PROJEK AKHIR/` hanya memuat sisa konfigurasi yang cocok dengan salinan. Kedua folder asal tetap tersedia.
- 98 berkas sumber cocok SHA-256 saat disalin. Tiga panduan agen tersedia di `docs/agents/`. Aturan Git dan Docker mengecualikan data lokal serta file database. Repo induk tidak memiliki riwayat commit AquaGuard dan commit HEAD induk tetap sama.
- `docker compose --profile verify config --quiet` lulus dengan default dan dengan `--env-file .env.example`. Sebanyak 12 referensi Compose/Dockerfile dan 103 tautan atau anchor Markdown lokal diperiksa. Aplikasi, tes, dan deliverable tetap identik dengan sumber. Verifikasi fase ini terbatas pada restrukturisasi.
- Nama `AquaGuard` bersifat sementara. Ganti ke `PID-C-XX` setelah nomor kelompok dikonfirmasi. Inisialisasi Git dan publikasi menunggu persetujuan.

## Phase 6.2 ? 28 Nov 2026

- Repo Git mandiri dibuat dengan branch `main`. Root dan konfigurasi Git diperiksa. Nama dan email tersedia dalam konfigurasi efektif. Index, riwayat commit, dan remote masih kosong.
- `git check-ignore` dan audit kandidat memeriksa kredensial, data runtime, volume, cache, log, dan pengaturan editor. Contoh konfigurasi dan berkas baseline tetap masuk kandidat. Password contoh merupakan nilai demo lokal.
- Commit awal dan publikasi menunggu persetujuan. Tim masih perlu nomor kelompok, bukti kontribusi nyata, video, refleksi, dan akses dosen. [Alur Git](GIT-WORKFLOW.md)

## Penyerahan

**GO untuk rehearsal dan review visual. NO-GO untuk pengumpulan resmi.** Ikuti [checklist audit](COMPLIANCE.md#checklist-penyerahan) untuk persetujuan visual, video, refleksi, riwayat Git, uji clone, akses dosen, dan pengiriman satu URL GitHub di BRONE.

Stack audit dihentikan dengan `docker compose stop` untuk membebaskan RAM. Ketujuh volume audit tetap tersedia dan stack utama terpantau healthy.

## Troubleshooting Spark full window — 6 Des 2026

- `git status -sb` mengonfirmasi branch `test/full-spark-window`; tidak ada proses `tests/run.py` aktif. Project diagnosis `aquaguard-test-9f983ac2a0b0` dan seluruh layanan intinya healthy. Volume target dipertahankan. `deploy/mysql/02-access.sh` sudah LF; `.gitattributes` kini menetapkan `deploy/mysql/02-access.sh text eol=lf`.
- Airflow mencatat `test-seven-days` selesai pukul 12:49:58 UTC dan `test-retry` pukul 12:50:51 UTC. Simulator run `live-1796562792-42` baru mulai pukul 13:13:12 UTC, sehingga keterlambatan run tersebut bukan akibat backfill/ETL yang masih berjalan.
- Arsip MongoDB mengukur selisih event–Kafka LogAppendTime median per menit dari 0,63 detik pada menit pertama menjadi 38,89 detik pada menit terakhir, bertambah sekitar 3,8 detik per menit. Probe langsung MQTT mengukur keterlambatan event sekitar 34,91 detik, sementara Kafka consumer lag hanya 4/8/8 pesan dan Spark tetap memproses sekitar 100 pesan per batch. SQLite live mencatat 6.213 flag `too_late`; dashboard berhenti memajukan event-time karena toleransi 10 detik. Ini melokalisasi keterlambatan sebelum MQTT, bukan pada bridge, Kafka, atau Spark.
- Pengukuran runtime menemukan `time.sleep(20)` berjalan 21,8517 detik menurut UTC wall clock tetapi 20,0001 detik menurut `time.monotonic()`. Simulator menjadwalkan tick berulang memakai deadline monotonic tetap, sedangkan event timestamp dan batas live memakai waktu UTC. `src/aquaguard/simulator.py` kini menghitung ulang sisa waktu ke deadline epoch UTC pada setiap tick agar perubahan laju/jeda wall clock tidak menumpuk sebagai keterlambatan event. Generator murni 44 tick/601 delivery selesai 0,004 detik; 601 publish+ack QoS1 di MQTT memerlukan 1,442 detik, sehingga throughput publisher bukan hambatan.
- Setelah perubahan penjadwalan, `py -3.13 tests/run.py unit` kembali lulus 7 tes. Image worker project diagnosis dibangun melalui layanan `bridge`, lalu hanya container simulator dibuat ulang. Run baru `live-1796563654-42` terus maju melewati 2:40–2:53: event-time dashboard bertambah dari +90 detik pada 13:29:22 UTC menjadi +330 detik pada 13:33:17 UTC; umur tampilan stabil 14–20 detik dengan Spark's 10-second holdback. Pada 13:30:53 UTC, payload MQTT dan MongoDB `received_at`/Kafka LogAppendTime sama-sama menunjukkan event 13:30:53. Volume target dan backfill tetap utuh.
- Tahap diagnosis selesai; project diagnosis dihentikan dengan `docker compose stop` tanpa menghapus tujuh volume. `py -3.13 tests/run.py unit` lulus dengan 7 tes.
- `py -3.13 tests/run.py integration --full-ten-minute` lulus pada project terisolasi `aquaguard-test-5e3b4d8dc358` untuk simulator run `live-1796564078-42`. Backfill 12.144.182 pengiriman, ETL tujuh hari, retry checksum, W3, dan W5 lulus. Runner menunggu window UTC penuh selama 343,8 detik; checkpoint mengeluarkan `"ten_minute_window_observed_seconds": 600` dan `[PASS] Verify all 600 seconds in the Spark window`. Output akhir memuat `[PASS] integration suite`; proses berakhir dengan exit code 0. Layanan dihentikan, volume pengujian dipertahankan.
- Perubahan sesi ini telah divalidasi dengan `git diff --check` tanpa temuan. Tahap pengujian selesai; tunggu review/arah berikutnya. Tidak ada commit atau push.
