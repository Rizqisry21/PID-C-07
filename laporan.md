# AquaGuard

Laporan teknis PID · Topik 2 Varian B — Stasiun Pompa Air

AquaGuard memantau stasiun distribusi air simulasi. Operator dapat menilai debit stasiun, melihat peringatan sebelum pompa trip, dan membandingkan downtime harian. Pipeline menyimpan pembacaan mentah untuk memeriksa ulang kualitas sensor dan kejadian operasi.

## Arsitektur

```mermaid
flowchart LR
    S[Simulator Python] --> M[MQTT Mosquitto]
    M --> B[Bridge MQTT–Kafka]
    B --> K[Kafka]
    K --> R[Raw writer]
    R --> G[(MongoDB)]
    K --> P[Spark Structured Streaming]
    P --> L[(SQLite WAL)]
    S -->|Backfill 1 Hz| G
    G --> A[Airflow + Pandas]
    C[(Master MySQL)] --> A
    C --> P
    A --> W[(Warehouse MySQL)]
    L --> D[Dashboard Flask]
    W --> D
```

Compose menjalankan satu node per layanan. Kafka dibagi antara consumer raw dan Spark, sehingga validasi live tidak menghapus data mentah. Spark menyimpan checkpoint sumber di volume yang sama dengan SQLite. Setiap commit SQLite mengikat offset Kafka, state deteksi, dan keluaran batch. Dashboard membuka koneksi SQLite read-only. Airflow menjalankan ETL harian pukul 00.05 UTC untuk tanggal sebelumnya, dan menjalankan ulang partisi tanggal ketika dipicu manual.

## Telemetri dan kontrak

Lima pompa P01–P05 menghasilkan satu sampel per perangkat per detik. Setiap pompa memiliki dua sensor tekanan hisap dan buang, satu flowmeter, dan satu sensor motor. Debit, daya beban (diwakili arus), tekanan, dan suhu mengikuti kondisi pompa. Seed, skenario, serta tingkat injeksi dapat disetel. Korelasi antarperangkat memakai `machine_id` dan detik event UTC.

| Perangkat | Unit | Field utama |
| --- | ---: | --- |
| PT1 dan PT2 | 10 | `suction_bar`, `discharge_bar` |
| FT1 | 5 | `flow_m3h` |
| MT1 | 5 | `current_a`, `motor_temp_c`, `status`, `down_reason` |

Envelope berisi `schema_version`, `run_id`, `event_id`, `delivery_id`, `device_id`, `device_type`, `machine_id`, `timestamp`, dan `data`. `event_id` stabil untuk satu sampel. Duplikat yang disimulasikan memakai `delivery_id` baru. Retry transport mempertahankan ID pengiriman. Kafka memakai ID pompa sebagai key. Data tekanan menggunakan bar, debit m³/jam, arus A, dan suhu °C. Status motor dan alasan berhenti berasal dari payload motor. [Skema JSON](src/contracts/telemetry-v1.schema.json).

MongoDB menyimpan payload live asli dengan metadata Kafka. Backfill menyimpan waktu tiba, payload, dan tag kualitas dalam chunk JSON per jam kedatangan terkompresi zlib. Arsip 20–26 Nov 2026 UTC memuat **12.096.000 sampel kanonik** dan **12.144.182 pengiriman** dalam **169 chunk** (311,9 MiB payload terkompresi). Audit mendekompresi arsip, memeriksa envelope, dan mencocokkan setiap tag dengan manifest berdasarkan ID pengiriman dan waktu tiba.

## Warehouse dan cakupan

```mermaid
erDiagram
    dim_machine ||--o{ fact_machine_hourly : pump_id
    dim_machine ||--o{ fact_downtime_event : pump_id
    dim_machine ||--o{ fact_alert : pump_id
    dim_machine ||--o{ dim_sensor : pump_id
    dim_time ||--o{ fact_machine_hourly : hour_start
    dim_time ||--o{ fact_downtime_event : hour_start
    dim_time ||--o{ fact_alert : hour_start
    dim_failure_type ||--o{ fact_alert : code
```

| Tabel | Grain dan dimensi |
| --- | --- |
| `fact_machine_hourly` | Satu run, pompa, dan jam UTC. Bergabung dengan `dim_machine` dan `dim_time`. Menyimpan detik status, ringkasan arus/debit, dan detik valid. |
| `fact_downtime_event` | Satu segmen downtime tak terencana per pompa, dipotong pada tengah malam UTC. Bergabung dengan `dim_machine` dan `dim_time`. |
| `fact_alert` | Satu alarm per run, pompa, jenis, dan waktu buka. Bergabung dengan `dim_machine`, `dim_time`, dan `dim_failure_type`. |
| `dim_sensor` | Inventaris perangkat dan lokasi ukur, ditautkan ke `dim_machine`. Kedua dimensi aset diturunkan dari master MySQL. |

`data_quality_daily` menyimpan hitungan terpisah per run, tanggal, dan jenis masalah. `etl_day` menyimpan jumlah pengiriman, konfigurasi ambang, dan state akhir hari. ETL memproses frame Pandas per jam dan mengganti satu partisi run/tanggal secara transaksional. Warehouse menjawab peringkat downtime/alarm dari fakta, serta tren availability dari `availability_daily`. Audit memeriksa 840 fakta jam dan 35 baris pompa-hari.

## Aturan dan temuan pengujian

Spark menghasilkan window 1 dan 10 menit untuk arus rata-rata dan puncak per pompa, serta debit total stasiun. Dashboard menandai window parsial dan jumlah observasi valid. Batas laten live 10 detik dan batas batch 60 detik menjelaskan perbedaan cakupan saat input terlambat.

1. **Dry-run P02.** Tiga detik `RUN` berturut-turut dengan debit ≤5 m³/jam dan arus ≤60% median sehat memicu alarm. Kalibrasi W5 mengukur median arus turun 50,39 → 13,51 A dan median debit 1,56 m³/jam saat degradasi. Riwayat memberi peringatan 238 detik sebelum trip.
2. **Kavitasi P04.** Window 60 detik memerlukan 45 detik dengan hisap <0,45 bar dan simpangan baku debit ≥15 m³/jam pada sampel hisap rendah. Kalibrasi W5 mengukur hisap maksimum 0,371 bar dan simpangan baku debit 28,06 m³/jam. Riwayat memberi 856 detik peringatan sebelum trip.
3. **Availability harian.** P02 mencatat 95,83% pada 21 Nov UTC dengan downtime satu jam dan P04 91,67% pada 23 Nov UTC dengan downtime dua jam. Penghentian P05 yang terencana selama 30 menit keluar dari penyebut. Rumusnya `RUN / (RUN + DOWN tak terencana)`. Idle dan waktu tanpa status valid tercatat sebagai cakupan tersendiri. Penyebut nol menghasilkan nilai kosong.

Audit W6 mengamati run live `live-1795765365-42` memberi 118 detik peringatan dry-run P02 dan 106 detik peringatan kavitasi P04. Replay dengan aturan dan batas live yang sama menghasilkan dua alarm pada detik yang sama.

### Kualitas pengiriman

Validasi fisik membuang field yang tidak mungkin atau kosong dari agregasi. Nilai sah seperti arus rendah saat dry-run tetap masuk analisis. Deduplikasi membedakan sampel yang sama dari retry transport. Deteksi stuck memakai 30 detik nilai hisap identik saat `RUN`, dengan variasi kanal pasangan ≥0,02 bar. Jika terkonfirmasi, tekanan hisap memakai kanal yang masih valid. Tag injeksi hanya dipakai untuk audit.

| Masalah | Disisipkan | Terdeteksi | Cocok |
| --- | ---: | ---: | ---: |
| Missing | 47.965 | 47.965 | 47.965 |
| Spike | 47.794 | 47.794 | 47.794 |
| Late | 71.994 | 71.994 | 71.994 |
| Duplicate | 48.182 | 48.182 | 48.182 |
| Stuck | 31.770 | 11.312 | 11.311 |

Audit ulang arsip kalibrasi W5 (19–25 Nov UTC) menemukan 706 episode stuck yang masing-masing berisi 45 pengiriman. Aturan awal menangkap 667 episode dan 10.052 pengiriman berlabel. Pembacaan pasangan yang hilang sempat me-reset waktu tahan pada kanal yang masih melapor. Setelah perbaikan, **706/706 episode** terkonfirmasi, dengan jeda 27–29 detik dari awal tag (median 29). Jeda 27 detik muncul saat nilai identik sudah terlihat sebelum injeksi. Satu flag tanpa tag berada tepat setelah injeksi PT2 pada P04, ketika nilai terbulatkan masih sama. Konfirmasi satu episode tidak berarti seluruh pembacaan episode dapat dibedakan dari nilai konstan yang sah.

Manifest arsip W6 yang dibuat ulang di direktori baru cocok byte-per-byte dengan 247.705 baris asli. ETL dapat memulihkan 35.916 pengiriman yang melewati batas live tetapi masih dalam batas batch.

## Pengujian otomatis

`tests/run.py unit` menjalankan pengujian kontrak telemetri, repeatability simulator, sanitasi field, dan siklus hidup signature dengan pustaka standar Python. `tests/run.py integration` memakai verifier W3 dan W5 pada Compose terisolasi. Tes memeriksa ingest hingga dashboard, tujuh hari arsip, audit kualitas, availability harian, dan kecocokan waktu alarm live dengan replay. DAG Airflow memproses ulang satu tanggal dan runner membandingkan SHA-256 fakta, audit, dan state semua tanggal.

Suite memakai fixture simulasi seed 42. Hasil mencakup perilaku yang terukur dari skenario itu. Pemeriksaan tata letak browser dan pemulihan restart tetap merujuk bukti audit W6 dan Phase 3.6. Perintah lengkap tersedia di [README](README.md#suite-pengujian-otomatis).

Tujuh tes unit lulus pada Python 3.12 dan 3.14. Integrasi mencocokkan 20 payload Kafka, memuat 840 fakta jam, dan mereplay dua alarm pada detik asli. Retry 21 Nov UTC menghasilkan SHA-256 yang sama. W3 mengukur 304 detik pada window 10 menit yang sedang berjalan. Uji window tertutup tercatat pada audit W6. Saat host terjeda, Airflow melanjutkan pemrosesan dan simulator uji direstart sebelum pemeriksaan live.

## Batasan dan pengungkapan AI

- Data berasal dari skenario simulasi. Ambang lokal perlu kalibrasi dan validasi terhadap histori pompa lapangan sebelum dipakai untuk keputusan operasi.
- Jalur live mengutamakan ketepatan waktu. Batch dapat mengembalikan sebagian sampel yang telat untuk jalur live. Episode stuck dengan bukti pasangan yang kurang tetap ambigu.
- Arsip packed menyimpan setiap payload, waktu tiba simulasi, dan tag kualitas. Query per pengiriman historis perlu mendekompresi chunk jam. Konfirmasi dosen diperlukan bila penilaian mensyaratkan satu dokumen MongoDB untuk setiap pengiriman historis.
- Deploy lokal di Docker Desktop Linux/amd64 sudah diuji dengan volume baru dan pemulihan proses. Replikasi di komputer dosen dan akses GitHub perlu diperiksa saat penyerahan.
- OpenAI Codex membantu analisis persyaratan, implementasi simulator dan pipeline, ETL, aturan deteksi, dashboard, QA, suite pengujian otomatis, diagnosis keterlambatan event-time live terhadap waktu MQTT/Kafka, serta penyusunan dokumentasi dan slide. Nama, kontribusi, refleksi, dan penjelasan individu diisi anggota berdasarkan pekerjaan yang dapat dibuktikan.

Perintah, hasil integrasi, dan jejak rubrik tersedia di [catatan audit](docs/PROGRESS.md). Rekaman mengikuti [naskah demo](docs/DEMO.md).
