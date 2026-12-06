# AquaGuard | PID-C-07

**Proyek Akhir Pengolahan dan Integrasi Data · Kelompok 7 · Topik 2B — Industrial Predictive Maintenance (Stasiun Pompa Air)**

AquaGuard memantau lima pompa distribusi air menggunakan 20 perangkat simulasi Python. Setiap perangkat mengirim sekitar satu sampel per detik. Dashboard Flask menampilkan kondisi pompa secara real-time, alarm *dry-run* dan kavitasi, serta riwayat *availability* harian per pompa.

## Alur data

- **Real-time** — Simulator Python mengirim telemetri JSON ke Mosquitto (MQTT). Bridge meneruskannya ke Kafka. Spark Structured Streaming menghitung agregat 1 dan 10 menit serta mendeteksi alarm. Dashboard membaca hasil live dari SQLite.
- **Historis** — Consumer Kafka menyimpan pesan mentah di MongoDB. Simulator juga mengisi MongoDB dengan tujuh hari data backfill. Airflow mengorkestrasi ETL Pandas, memeriksa kualitas data, dan memuat star schema MySQL dengan referensi perangkat dan ambang dari master data. Dashboard membaca riwayat dari warehouse.
- **Kualitas data** — Simulator menyisipkan nilai hilang, duplikat, nilai di luar rentang, pengiriman terlambat, dan pembacaan sensor yang macet. Jumlah injeksi, hasil deteksi, dan penanganannya tersedia di [laporan teknis](laporan.md#kualitas-pengiriman).

## Persyaratan

Jalankan Docker Engine (misalnya Docker Desktop) dalam mode Linux containers dan gunakan Docker Compose. Build pertama memerlukan akses ke registry, PyPI, dan Maven Central. Setelah build, layanan berjalan dalam jaringan Compose lokal.

## Jalankan dari nol

Buka PowerShell di folder yang berisi [docker-compose.yml](docker-compose.yml), lalu jalankan perintah berikut. Untuk instalasi pertama, baris pertama menyalin contoh konfigurasi jika `.env` belum ada.

```powershell
if (!(Test-Path .env)) { Copy-Item .env.example .env }
docker compose up -d --build --wait
docker compose ps --all
```

Buka [dashboard AquaGuard](http://127.0.0.1:8088/). Tampilan awal memerlukan beberapa batch Spark. Kafka init selesai dengan kode 0. Layanan lain seharusnya berstatus healthy. Port dashboard dapat diubah melalui `DASHBOARD_PORT`. Contoh konfigurasi lokal tersedia di [.env.example](.env.example). Jika perlu mengubah kredensial MySQL, edit `.env` sebelum menjalankan Compose pertama kali. Simpan `.env` hanya di komputer lokal.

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

## Hentikan layanan

```powershell
docker compose stop
```

Perintah ini mempertahankan volume data, termasuk SQLite dan checkpoint Spark, agar layanan dapat dilanjutkan.

## Dokumen proyek

| Dokumen | Isi |
| --- | --- |
| [Laporan teknis](laporan.md) | Arsitektur, telemetri, star schema, hasil kualitas data, signature, dan pengungkapan AI |
| [Kontrak telemetri](src/contracts/telemetry-v1.schema.json) | Skema pesan JSON yang digunakan simulator dan pipeline |
| [Slide](slides.pdf) dan [panduan demo](docs/DEMO.md) | Materi presentasi dan langkah demonstrasi |
| [Refleksi](refleksi/) | Folder refleksi individu |
| [Spesifikasi Topik 2B](TOPIK-2.md#varian-b--stasiun-pompa-air) | Ruang lingkup dan kriteria stasiun pompa air |
| [Ketentuan BRONE](docs/BRONE.txt), [brief awal](docs/README-TUGAS.md), dan [rubrik](RUBRIK.md) | Rujukan persyaratan dan penilaian mata kuliah |
