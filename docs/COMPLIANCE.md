# Audit kepatuhan AquaGuard

27 November 2026 · PID Topik 2 Varian B

**NO-GO untuk pengumpulan resmi.** Bukti teknis lokal mendukung stack dan signature. Video, tiga refleksi, riwayat Git AquaGuard, akses dosen, dan persetujuan visual masih terbuka.

Ketentuan BRONE memperjelas cara pengumpulan. Satu anggota mengirim tepat satu URL repositori GitHub kelompok melalui **Online text**. Repositori harus public atau private dengan akses dosen. Semua berkas wajib berada dalam repositori. Bobot dan ketentuan keterlambatan konsisten dengan rubrik lokal. Panduan menjalankan proyek berada di bagian atas README, diikuti teks tugas awal. [BRONE](BRONE.txt) · [README tugas awal](../README.md#proyek-akhir-pengolahan-dan-integrasi-data) · [RUBRIK](../RUBRIK.md) · [Topik 2B](../TOPIK-2.md#varian-b--stasiun-pompa-air)

**PASS** menandai bukti lokal, **PARTIAL** bukti yang masih terbatas, **FAIL** persyaratan yang belum terpenuhi, **UNVERIFIED** pemeriksaan yang belum dapat dibuktikan, dan **MANUAL** tindakan atau penilaian manusia. Bukti uji sebelumnya dirujuk sebagai W3, W5, 3.6, W6, atau Phase 5 sesuai bagian di [tracker](PROGRESS.md).

## Stack, skala, dan raw storage

| Persyaratan | Implementasi | Bukti aktual | Status dan tindak lanjut |
| --- | --- | --- | --- |
| Simulator Python, MQTT JSON, 20 perangkat @1 Hz | `simulator.py`, Mosquitto, kontrak v1 | W3 dan Phase 5 menemukan 60 event unik per perangkat pada satu menit. Audit MySQL menemukan 10 pressure, 5 flow, 5 motor untuk P01–P05. | PASS |
| MQTT → bridge → Kafka | `bridge.py`, `kafka-init`, topic `aquaguard.telemetry.v1` | W3 dan Phase 5 memeriksa 20 payload, key pompa, topik MQTT, partisi, dan offset Kafka terhadap arsip. | PASS |
| Spark Structured Streaming | `streaming.py`, checkpoint Kafka, SQLite WAL | W6 dan 3.6 mencocokkan enam target per window 60 dan 600 detik dengan MongoDB. W5 memverifikasi alarm live dan replay. | PASS |
| MongoDB raw live | `raw_writer.py`, `raw_telemetry` | Payload live dan metadata Kafka cocok byte-per-byte. W6 memverifikasi kemajuan offset setelah restart raw writer. | PASS |
| Backfill tujuh hari | `simulator.py`, `packed.py`, `backfill_runs`, `backfill_chunks` | W6 dan Phase 5 memuat 12.096.000 sampel unik dari 12.144.182 pengiriman, dengan 169 chunk dan 840 fakta jam. | PASS |
| Pemulihan raw historis dan label kualitas | `packed.read_chunks`, `etl.packed_rows`, manifest | Audit W6 mendekompresi seluruh arsip dan memulihkan 247.705 baris manifest byte-per-byte. Audit final mencocokkan ulang 2.402 payload, timestamp tiba, tag, dan urutan pada 120 detik pertama dengan simulator seed yang sama. | PASS lokal. Konfirmasi dosen jika arsip historis dinilai per dokumen MongoDB. Arsip batch memakai satu dokumen per jam tiba. |
| MySQL master mesin, identitas, lokasi, ambang | `deploy/mysql/01-schema.sql`, `mysql.thresholds` | Query baca mengonfirmasi satu stasiun, lima pompa, 20 perangkat dengan lokasi ukur dan sembilan ambang. Spark dan ETL membaca konfigurasi ini. | PASS |
| Pandas ETL dan penanganan kualitas | `etl.py`, `data_quality_daily` | W5 dan Phase 5 memuat tujuh tanggal dan mencocokkan hitungan per jenis. Retry W6 dan Phase 5 mempertahankan SHA-256 fakta, audit, dan state `55da7fb77a2f…`. | PASS |
| Airflow DAG terjadwal | `deploy/dags/aquaguard_daily.py` | W6 mengamati task terjadwal pukul 00.05 UTC selesai dan memuat 120 fakta untuk 26 Nov. Phase 5 menguji task manual untuk tujuh hari dan retry. | PASS |
| Star schema dengan ≥1 fakta dan ≥3 dimensi | `01-schema.sql`, `etl.py` | Tiga fakta dan empat dimensi. W5 menguji 840 baris pompa-jam, 35 pompa-hari, peringkat dan riwayat alarm. | PASS |
| Dashboard Flask live dan historis | `dashboard.py`, `templates/`, `static/` | W5 menguji API keduanya. Phase 3.6 lulus 35 kombinasi Chrome dan pemeriksaan data, filter, navigasi, tooltip, keadaan loading, stale, kegagalan dan pemulihan. Filter alarm tanpa hasil menampilkan keadaan kosong. | PASS fungsi lokal. Persetujuan visual MANUAL. |
| Compose lokal, simulator mandiri | `docker-compose.yml`, `Dockerfile`, `deploy/` | W6 dan Phase 5 menjalankan stack lokal dengan volume baru. Semua input berasal dari simulator. Image dan dependensi diunduh saat build awal. | PASS lokal |
| ≥3 jenis dirty yang dapat dikonfigurasi secara independen | `.env.example`, `simulator.py` | Unit dan W3 menguji injeksi missing, duplicate, spike, dan late/out-of-order. W6 juga mengaudit stuck melalui `--stuck-rate`. | PASS |
| Deteksi, penanganan, dan laporan tiap jenis | `telemetry.py`, Spark, `monitor.py`, `etl.py` | Missing 47.965, duplicate 48.182, spike 47.794, late 71.994 cocok semua. Field invalid dikeluarkan, sampel duplikat dikanonisasi, data sangat terlambat tetap tersimpan. Stuck 31.770 tag, 11.311 cocok dari 11.312 flag, 706 episode terkonfirmasi. | PASS lokal. Satu flag stuck ambigu setelah injeksi dan jeda konfirmasi per sampel diungkap dalam laporan. |

## Signature dan penerimaan Topik 2B

| Persyaratan | Implementasi | Bukti aktual | Status |
| --- | --- | --- | --- |
| Dry-run dari status RUN, debit dan arus | `monitor.py`, ambang MySQL | Fixture W5 menguji ketiga syarat dan tiga detik berurutan. P02 historis memberi 238 detik peringatan. | PASS |
| Kavitasi dari tekanan hisap dan variasi debit | `monitor.py`, ambang MySQL | Fixture memisahkan tekanan rendah saja dan variasi saja. Skenario P04 terukur ≤0,371 bar, simpangan baku debit 28,06 m³/jam dan lead time historis 856 detik. | PASS |
| Dua pompa degradasi/trip dalam tujuh hari | `simulator.schedule("history")` | W5 mencocokkan P02 dan P04 dengan dua alarm historis dan downtime satu serta dua jam. | PASS |
| Availability pompa-hari | `fact_machine_hourly`, `availability_daily` | W5 memeriksa rumus dan cakupan seluruh 35 baris, termasuk P02 95,83%, P04 91,67%, dan pengecualian 1.800 detik planned P05. Fixture melewati tengah malam UTC. | PASS |
| Arus rata-rata/maksimum dan debit total | `streaming.py`, target ST01 | W6 mencocokkan rata-rata, maksimum, nilai terakhir, dan cakupan untuk dua ukuran window. Total flow memakai lima flowmeter valid pada detik yang sama. | PASS |
| Alarm real-time tampil sebelum trip | `monitor.py`, `dashboard.py`, Alerts & events | W6 dan Phase 5 mengukur 118/106 detik pada P02/P04. Dashboard menampilkan kedua kode. Replay menghasilkan detik alarm identik. | PASS simulasi |
| Warehouse menjawab downtime, alert, tren harian | `dashboard.py`, tiga fakta dan view availability | W5 menguji peringkat P04/P02, jumlah alarm, 35 baris pompa-hari dan filter browser Phase 3.6. | PASS |
| Korelasi, event time, lifecycle, dan sensor vs operasi | `simulator.py`, `telemetry.py`, `monitor.py` | Korelasi debit–arus 0,983 dan debit–hisap −0,984. Unit membuktikan gap memutus debounce, satu alarm per episode setelah restore, dan clear sesudah pemulihan. Fixture sehat tanpa alarm. W6 menguji ambang suhu/tekanan serta pemisahan spike. | PASS fixture. Kinerja prediksi lapangan UNVERIFIED. |

## Rubrik dan kesiapan reproduksi

| Komponen | Maks. | Bukti dan status | Penilaian atau tindakan tersisa |
| --- | ---: | --- | --- |
| W1 Proposal | 7 | PASS kelengkapan. Diagram, daftar dan schema, pembagian tiga peran sementara, serta deklarasi 2B tertera di proposal. | MANUAL ketepatan waktu dan penerimaan dosen. [Proposal](proposal-w1.md) |
| W3 Checkpoint | 8 | PASS lokal untuk MQTT/Kafka, Spark window, MongoDB raw. | MANUAL ketepatan dan penerimaan dosen. |
| W5 Checkpoint | 10 | PASS lokal untuk Airflow/Pandas, star schema, dashboard live/historis, dan signature. | MANUAL ketepatan dan penerimaan dosen. |
| W6 Final | Milestone | PARTIAL. Laporan, slide, panduan demo dan hasil uji tersedia. | Selesaikan video, refleksi, bukti Git, dan demo kelompok. |
| Core stack | 25 | PASS lokal dari stack, skala, dan kualitas di atas. | Konfirmasi interpretasi packed bila diperlukan. |
| Signature | 10 | PASS pada skenario dan kriteria 2B di atas. | Tim mendemokan hasil dan batasan simulator. |
| Reprodusibilitas | 5 | PARTIAL. W6 memakai salinan sumber dan volume baru. Phase 5 membangun project baru tanpa port host. Health checks, init, dependency pinning, dan pemulihan W6 teruji. | UNVERIFIED clone GitHub final dan komputer dosen. Uji `docker compose up` dari clone setelah repositori siap. |
| Laporan | 10 | PASS lokal. Diagram alur dan relasi, kontrak, metode/angka kualitas, tiga temuan berbasis data, dan pengungkapan AI ditinjau. | Penilaian dosen. [Laporan](../laporan.md) |
| Presentasi/demo | 10 | PARTIAL. Lima slide diperiksa, tangkapan layar Phase 3.6 diperbarui dan naskah menargetkan 4:40. | MANUAL video ≤5 menit, akses video, dan demo. [Naskah](DEMO.md) |
| Individu | 15 per anggota | FAIL bukti saat ini. Nol berkas AquaGuard di indeks Git dan nol commit pada path proyek. Tiga template tersedia. | MANUAL kepemilikan nyata, tiga refleksi, dan tanya jawab. |
| Bonus | +5 maksimum | PASS kandidat tes lokal. Tujuh unit dan suite Compose isolasi lulus setelah pemulihan simulator uji dari jeda host. | MANUAL penilaian dosen. Nilai akhir dibatasi 100. |

Milestone terlambat yang lulus pada milestone berikutnya mendapat setengah nilai per item menurut rubrik. Bukti lokal mendukung fungsi, sementara tanggal penyerahan dan penerimaan resmi masih UNVERIFIED. Tabel ini menyatakan cakupan, bukan nilai yang diberikan.

Deploy W6 memakai Linux/amd64, Engine 29.4.0, dan Compose 5.1.1. Saat ETL, satu snapshot mencatat Spark 642 MiB, Airflow 548 MiB, MongoDB 412 MiB, dan MySQL 446 MiB. Payload packed sekitar 312 MiB. Image, unpack, dan volume membutuhkan ruang disk tambahan beberapa GiB. [Setup](../README.md) · [Bukti W6](PROGRESS.md#bukti-integrasi-w6--27-nov-2026)

## Kontribusi individu

Identitas, kepemilikan aktual, dan commit setiap anggota masih **UNVERIFIED**. Proposal hanya menetapkan peran sementara. Anggota dapat mengambil satu tugas yang sesuai dan mendokumentasikan perubahan, uji, serta commit mereka sendiri.

| Anggota | Peran sementara dan berkas rujukan | Pekerjaan yang dapat dikerjakan anggota | Topik tanya jawab | Bukti saat ini |
| --- | --- | --- | --- | --- |
| 1 | Ingestion & Streaming · `src/aquaguard/{simulator,bridge,streaming,monitor}.py` | Tambah uji edge case routing atau late event, lalu tunjukkan alur payload dan alarm pada demo. | Key partisi, event time vs waktu tiba, pembukaan dan clear alarm. | Identitas/commit belum tersedia. Template refleksi saja. |
| 2 | Data Engineering · `src/aquaguard/{packed,etl}.py`, `deploy/{mysql,dags}/` | Siapkan query pembanding hitungan kualitas atau availability dan verifikasi pada dataset uji terisolasi. | Grain fakta, pemulihan packed, idempotensi dan cutoff ETL. | Identitas/commit belum tersedia. Template refleksi saja. |
| 3 | Integration & Dashboard · `docker-compose.yml`, `src/aquaguard/{dashboard.py,static,templates}`, `tests/run.py` | Jalankan dan buktikan uji clone bersih atau reproduksi masalah UI dengan perbaikan terukur. Koordinasikan akses repositori/video. | Health check, volume, API live/historis, tampilan stale. | Identitas/commit belum tersedia. Template refleksi saja. |

## Checklist penyerahan

- [x] Tinjau source, konfigurasi Compose, README, laporan, slide, serta suite tes lokal.
- [ ] Tim menyetujui visual Phase 3.6 dan melakukan rehearsal. Tampilan Alerts memiliki ruang kosong saat hanya dua alarm. Telemetri lengkap di layar kecil memakai scroll horizontal.
- [ ] Tetapkan ID kelompok, kepemilikan aktual, dan nama/NIM. Setiap anggota mengisi `refleksi/NIM_Nama.md` dan menautkan commit sendiri.
- [ ] Tim merekam video terbaru ≤5 menit. Simpan sebagai `video-demo.mp4` atau berkas `video-demo.link` yang berisi tautan teruji. [Checklist rekaman](DEMO.md)
- [ ] Koordinator menyiapkan repo GitHub kelompok. AquaGuard memiliki repositori Git lokal mandiri dengan branch `main`. Commit dan remote masih menunggu persetujuan. Riwayat repo induk tidak memuat commit pada path proyek. ID repo dan akses dosen belum diverifikasi.
- [ ] Koordinator memeriksa clone bersih, berkas wajib, riwayat kontribusi, akses dosen dan video. Satu anggota mengirim tepat satu URL di BRONE Online text.

Sertakan konfigurasi `deploy/`, `Dockerfile`, `.dockerignore`, `.env.example`, sumber `src/`, suite `tests/`, dan dokumentasi yang dirujuk. Keluarkan `.env`, `runtime/`, volume, cache, log lokal, dan virtual environment. Persetujuan team diperlukan sebelum tindakan publikasi.
