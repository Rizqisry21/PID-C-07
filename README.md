# AquaGuard

Simulasi pemantauan lima pompa distribusi air untuk PID Topik 2 Varian B. Dashboard memakai telemetri Spark dan riwayat dari warehouse MySQL.

Bagian atas ini berisi panduan menjalankan AquaGuard. Instruksi penyerahan terbaru tersedia pada [salinan BRONE](docs/BRONE.txt). [README tugas awal](#proyek-akhir-pengolahan-dan-integrasi-data) tetap tersedia di bawah, bersama [rubrik](RUBRIK.md) dan [spesifikasi Topik 2](TOPIK-2.md#varian-b--stasiun-pompa-air).

## Mulai dari folder bersih

Jalankan Docker Engine dalam mode Linux containers dan gunakan Docker Compose. Build pertama memerlukan akses registry, PyPI, dan Maven Central. Setelah build, layanan berjalan dalam jaringan Compose lokal.

```powershell
docker compose up -d --build --wait
docker compose ps --all
```

Buka [dashboard AquaGuard](http://127.0.0.1:8088/). Tampilan awal memerlukan beberapa batch Spark. Kafka init selesai dengan kode 0. Layanan lain seharusnya berstatus healthy. Port dashboard dapat diubah melalui `DASHBOARD_PORT`. Contoh konfigurasi lokal tersedia di [.env.example](.env.example). Terapkan perubahan kredensial MySQL sebelum volume baru diinisialisasi.

## Siapkan riwayat tujuh hari

Simpan nilai `$start` bersama ID run agar proses bisa diulang dengan parameter yang sama. Jalankan pada UTC hari ini untuk tujuh tanggal lengkap sebelumnya.

```powershell
$start = [DateTime]::UtcNow.Date.AddDays(-7).ToString('yyyy-MM-dd')
docker compose run --rm --no-deps simulator backfill --packed --scenario history --start $start --days 7 --seed 42 --stuck-rate 0.00025 --run-id w5-history
@'
import json, os, subprocess
conf = {"date": os.environ["AQUAGUARD_START"], "days": 7, "run_id": "w5-history"}
subprocess.run(["airflow", "dags", "trigger", "aquaguard_daily", "--conf", json.dumps(conf)], check=True)
'@ | docker compose exec -T -e "AQUAGUARD_START=$start" airflow python -
docker compose exec -T airflow airflow dags list-runs -d aquaguard_daily -o json
```

Saat run sukses, buka **Historical analysis** dan pilih dataset `w5-history`. Jadwal harian pukul 00.05 UTC memproses tanggal sebelumnya saat sumber tersedia. Jika memakai tanggal atau seed berbeda, buat ID run baru. Verifier demo memakai ID `w5-history` secara default.

## Verifikasi dan demo

```powershell
docker compose run --rm --no-deps checkpoint
docker compose exec -T airflow python -m aquaguard.verify_w5
```

Untuk W3, tunggu satu menit UTC lengkap dan waktu untuk pengiriman terlambat. Tambahkan `--full-ten-minute` setelah satu window UTC 10 menit penuh sejak run dimulai. Untuk W5, gunakan data historis di atas dan biarkan simulator demo berjalan sekitar lima menit. Skenario demo menjalankan dry-run P02, kavitasi P04, dan penghentian terencana P05. Lihat [naskah demo](docs/DEMO.md), [slide](slides.pdf), [laporan teknis](laporan.md), dan [catatan audit](docs/PROGRESS.md).

### Suite pengujian otomatis

```powershell
py -3.12 tests/run.py unit
py -3.12 tests/run.py integration
py -3.12 tests/run.py integration --full-ten-minute
```

Di Linux atau macOS dengan Python 3.11+, gunakan `python3` sebagai pengganti `py -3.12`. Mode `unit` memakai pustaka standar Python untuk menguji kontrak, simulator, kualitas field, dan signature. Mode `integration` memakai Docker Compose lokal untuk menjalankan verifier W3/W5, backfill 20–26 Nov 2026 UTC, DAG Airflow, serta pembandingan checksum sebelum dan sesudah retry partisi warehouse.

Integrasi memakai project, image aplikasi, jaringan, dan volume uji tersendiri. Dashboard hanya diakses dari dalam jaringan uji. Siapkan ruang untuk image dan volume ekstra. Suite menunggu sedikitnya lima menit event time live, lalu menghentikan layanan uji dan menyimpan volume untuk inspeksi. Direktori konfigurasi uji dicetak di terminal dan diabaikan Git. Jaga host tetap aktif selama pengujian. Pada verifier W5, skenario live lima menit perlu berlangsung dalam satu tanggal UTC.

Suite standar memeriksa window 1 dan 10 menit dengan data yang telah tersedia. Mode `integration --full-ten-minute` juga menunggu satu window UTC 10 menit yang utuh setelah startup dan memverifikasi 600 detik terhadap arsip MongoDB. Bergantung pada waktu mulai, penutupan window pertama dapat memerlukan sekitar 20 menit sejak simulator aktif, ditambah waktu pemrosesan Spark. Hasil suite standar tercatat di [catatan audit](docs/PROGRESS.md#bukti-phase-5--27-nov-2026).

## Pemecahan masalah

| Gejala | Pemeriksaan |
| --- | --- |
| Docker Engine tidak terhubung | Jalankan Docker Desktop, tunggu Linux engine, lalu cek `docker version`. |
| Dashboard kosong atau stale | Cek `docker compose ps` dan `docker compose logs --tail 40 simulator bridge spark dashboard`. Event time berjarak sekitar 10 detik ditambah waktu microbatch dalam kondisi normal. |
| Telemetri tetap stale setelah host sleep | Jalankan `docker compose restart simulator` untuk memulai run live baru. Tunggu sekitar lima menit sebelum verifikasi kedua trip demo. Volume historis tetap tersedia. |
| Riwayat kosong | Periksa status DAG dan jalankan trigger dengan tanggal dan ID run yang sesuai dengan arsip. |
| Backfill menolak ID run | Gunakan tanggal, seed, dan skenario asli atau ID run baru. |
| Port dashboard sudah dipakai | Pilih port loopback lain dengan `DASHBOARD_PORT`. |
| Build gagal saat ekstraksi image | Cek ruang disk Docker Desktop. Image inti perlu beberapa GiB pada build pertama. |

Gunakan `docker compose stop` untuk menghentikan layanan dan menyimpan data. Pertahankan SQLite dan checkpoint Spark dalam volume bernama yang sama saat melanjutkan live.

---

# Proyek Akhir Pengolahan dan Integrasi Data

Proyek kelompok penutup mata kuliah PID. Selama 10 minggu Anda telah mempelajari MySQL, MongoDB, ETL-Pandas, data quality, data warehouse, Airflow, batch dan stream processing, Kafka, IoT-Kafka, dan Spark. Proyek ini menggabungkan **seluruh materi tersebut** menjadi satu _pipeline_ data _end-to-end_ untuk sistem siber-fisik.

## Ketentuan Umum

- Kelompok terdiri dari **3–4 mahasiswa**.
- Terdapat **5 topik**, masing-masing dengan **Varian A dan Varian B**. Setiap kelompok mengerjakan satu varian sesuai pemetaan dosen.
- Semua data berasal dari **simulator Python buatan kelompok sendiri**. Tidak memakai perangkat keras fisik.
- Seluruh sistem berjalan **lokal dengan Docker Compose** tanpa layanan cloud berbayar dan harus dapat dijalankan ulang di komputer dosen.
- Dua kelompok pada topik yang sama mengerjakan varian berbeda dan **wajib membangun simulator serta kode masing-masing**.

## Daftar Topik

| No  | Topik                                                  | Varian A              | Varian B              |
| --- | ------------------------------------------------------ | --------------------- | --------------------- |
| 1   | [Smart Building Energy](TOPIK-1.md)                    | Gedung perkantoran    | Rumah sakit           |
| 2   | [Industrial Predictive Maintenance](TOPIK-2.md)        | Lini produksi CNC     | Stasiun pompa air     |
| 3   | [Smart Greenhouse / Precision Agriculture](TOPIK-3.md) | Greenhouse hidroponik | Irigasi lahan terbuka |
| 4   | [Fleet Telematics](TOPIK-4.md)                         | Bus kota              | Truk logistik         |
| 5   | [Data Center / Network Telemetry](TOPIK-5.md)          | Rak server            | Jaringan kampus       |

## Pemetaan Kelompok

Diisi oleh dosen.

| Topik                                 | Varian A   | Varian B   |
| ------------------------------------- | ---------- | ---------- |
| 1 — Smart Building Energy             | PID-C-\_\_ | PID-C-\_\_ |
| 2 — Industrial Predictive Maintenance | PID-C-\_\_ | PID-C-\_\_ |
| 3 — Smart Greenhouse / Agriculture    | PID-C-\_\_ | PID-C-\_\_ |
| 4 — Fleet Telematics                  | PID-C-\_\_ | PID-C-\_\_ |
| 5 — Data Center / Network Telemetry   | PID-C-\_\_ | PID-C-\_\_ |

## Core Stack (Wajib untuk Semua Topik)

```text
Simulator Python ──MQTT──▶ Bridge ──▶ Kafka ──▶ Spark Structured Streaming ──▶ Alert + agregat real-time
                                         │                                          │
                                         ▼                                          ▼
                                   MongoDB (raw)                              Dashboard
                                         │                                 (Grafana / Flask)
                                         ▼                                          ▲
  MySQL (master data) ──▶ Airflow DAG: ETL Pandas + data quality ──▶ Data warehouse (star schema)
```

| Komponen          | Ketentuan                                                             | Modul rujukan                    |
| ----------------- | --------------------------------------------------------------------- | -------------------------------- |
| Simulator         | Python, publish JSON ke MQTT, menyisipkan data kotor                  | `iot-kafka/`                     |
| Ingestion         | MQTT → Kafka (bridge)                                                 | `iot-kafka/`, `stream/`          |
| Stream processing | Spark Structured Streaming: agregasi _windowed_ dan alert real-time   | `spark/`, `batch-stream/`        |
| Raw storage       | MongoDB menyimpan pesan mentah                                        | `mongo/`                         |
| Master data       | MySQL menyimpan data referensi (perangkat, lokasi, ambang batas)      | `Mysql/`                         |
| Batch ETL         | Pandas dengan pemeriksaan dan penanganan data quality                 | `ETL-Pandas/`, `data-quality/`   |
| Orkestrasi        | Airflow DAG terjadwal untuk ETL dan pemuatan warehouse                | `airflow/`                       |
| Data warehouse    | Star schema (minimal 1 tabel fakta, 3 dimensi), PostgreSQL atau MySQL | `Load-data ke warehouse/`        |
| Dashboard         | Grafana atau Flask, menampilkan tampilan real-time **dan** historis   | `iot-kafka/`, `spark/`, `steam/` |

## Skala Minimum

- Minimal **20 perangkat simulasi**.
- Laju sekitar **1 pesan per detik per perangkat**.
- Minimal **7 hari data historis** hasil _backfill_ untuk warehouse dan DAG.
- Minimal **3 jenis data kotor** yang disisipkan simulator secara sengaja dan terkontrol (persentase dapat diatur), dipilih dari:
  - nilai hilang (_missing_/`null`)
  - pesan duplikat
  - nilai di luar rentang fisik (_out-of-range_)
  - pesan terlambat atau tidak berurutan (_late/out-of-order_)
  - format tidak konsisten (satuan, huruf besar-kecil, format waktu)

Pipeline wajib **mendeteksi, melaporkan, dan menangani** setiap jenis data kotor tersebut. Laporan harus menyebutkan berapa yang disisipkan dan berapa yang tertangkap.

## Tantangan Signature

Setiap varian memiliki satu **tantangan signature** khas domain (lihat berkas topik). Tantangan ini dikerjakan dengan metode **berbasis aturan atau statistik** (ambang batas, z-score, rata-rata bergerak, tren linear). Model machine learning bersifat **opsional sebagai bonus**.

## Milestone

Setiap milestone diperiksa dengan daftar _pass/fail_.

| Minggu | Milestone    | Item yang diperiksa                                                                                                                                          |
| ------ | ------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| W1     | Proposal     | 1. Diagram arsitektur · 2. Daftar perangkat dan skema pesan · 3. Pembagian peran · 4. Varian yang dikerjakan                                                 |
| W3     | Checkpoint 1 | 1. Simulator publish ke MQTT → Kafka · 2. Spark streaming menghasilkan agregat _windowed_ · 3. Data mentah masuk MongoDB                                     |
| W5     | Checkpoint 2 | 1. Airflow DAG menjalankan ETL dengan data quality · 2. Warehouse star schema terisi · 3. Dashboard real-time dan historis · 4. Tantangan signature berjalan |
| W6     | Final        | 1. Demo penuh · 2. Laporan · 3. Slide dan video demo · 4. Refleksi individu                                                                                  |

## Pembagian Peran (Disarankan)

| Peran                        | Tanggung jawab utama                               |
| ---------------------------- | -------------------------------------------------- |
| Ingestion & Streaming        | Simulator, MQTT, Kafka, Spark Structured Streaming |
| Storage & Warehouse          | MongoDB, MySQL, desain dan pemuatan star schema    |
| Orchestration & Data Quality | Airflow DAG, ETL Pandas, pemeriksaan data quality  |
| Dashboard & Integration      | Dashboard, Docker Compose, integrasi end-to-end    |

Untuk kelompok 3 orang, dua peran boleh digabung. Peran bersifat saran, tetapi **setiap anggota wajib memiliki minimal satu komponen** yang terlihat dari riwayat commit Git.

## Berkas yang Dikumpulkan

```text
PID-C-XX/
├── docker-compose.yml       # sistem berjalan dengan `docker compose up`
├── README.md                # langkah menjalankan dari nol
├── laporan.md               # arsitektur, skema, temuan data quality, analisis
├── slides.pdf
├── video-demo.(mp4|link)    # maksimal 5 menit, cadangan bila demo langsung gagal
├── refleksi/                # satu berkas per anggota: NIM_Nama.md
└── src/ ...                 # simulator, bridge, spark, dags, dashboard, sql
```

`laporan.md` minimal memuat: diagram arsitektur, skema pesan, star schema, ringkasan data quality (disisipkan vs. tertangkap), hasil tantangan signature, tiga temuan berbasis data, dan pernyataan penggunaan AI.

Jangan mengumpulkan volume database, virtual environment, atau kata sandi pribadi. Gunakan `.env.example` untuk kredensial.

## Kebijakan AI Generatif

AI generatif **boleh digunakan dengan pengungkapan**. Cantumkan di `laporan.md` bagian mana yang dibantu AI dan alat apa yang dipakai. Setiap anggota harus mampu menjelaskan komponen miliknya saat sesi tanya jawab; ketidakmampuan menjelaskan memengaruhi nilai kontribusi individu.

## Penilaian

Lihat [RUBRIK.md](RUBRIK.md).
