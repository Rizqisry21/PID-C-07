# Naskah dan checklist rekaman

Target durasi 4 menit 40 detik. Gunakan data asli dari run demo dan riwayat yang selesai dimuat.

| Waktu | Tampilkan | Narasi |
| --- | --- | --- |
| 00.00–00.30 | Slide pembuka dan diagram | AquaGuard memantau lima pompa dengan 20 perangkat pada 1 Hz. Ringkas pemisahan antara pemrosesan live dan historis. |
| 00.30–01.15 | `docker compose ps` dan keluaran checkpoint | Ikuti simulator → MQTT → bridge → Kafka. Tunjukkan contoh payload pada MongoDB, 20 payload yang cocok, dan 60 event unik per perangkat. |
| 01.15–02.05 | Log Spark, Station overview, dan Pump monitoring | Kaitkan microbatch Spark dengan window di checkpoint. Ubah Flow ke Current, pilih pompa, buka tooltip, dan tunjukkan waktu event serta cakupan 1/10 menit. |
| 02.05–03.00 | Alerts & events dan log trip | Tampilkan dry-run P02 dan kavitasi P04. Cocokkan waktu alarm dengan trip pada run yang sama. |
| 03.00–04.00 | Airflow, hasil warehouse, dan Historical analysis | Tampilkan run DAG sukses dan 840 fakta jam dari verifier. Tunjukkan tujuh tanggal, availability, dan peringkat downtime. Jelaskan bahwa penghentian terencana dikeluarkan dari penyebut. |
| 04.00–04.40 | Data quality dan slide penutup | Bandingkan injected, detected, dan matched. Jelaskan jeda konfirmasi stuck dan satu pembacaan ambigu pada audit. |

## Sebelum rekam

- Siapkan riwayat sesuai [README](../README.md#siapkan-riwayat-tujuh-hari). Pastikan layanan sehat dan DAG sukses. Jika dashboard stale setelah host sleep, restart simulator untuk membuat run baru. Siapkan keluaran terminal sebelum merekam agar waktu rekaman dipakai untuk menjelaskan data.

```powershell
docker compose ps
docker compose logs --tail 8 simulator bridge raw-writer spark
docker compose run --rm --no-deps checkpoint
docker compose exec -T airflow airflow dags list-runs -d aquaguard_daily -o json
docker compose exec -T airflow python -m aquaguard.verify_w5
```

Untuk menampilkan satu payload asli pada segmen ingest, baca dokumen terbaru dari MongoDB.

```powershell
@'
from pymongo import MongoClient
with MongoClient("mongodb://mongo:27017") as client:
    row = client.aquaguard.raw_telemetry.find_one({"source": "live"}, sort=[("event_time", -1)])
    print(bytes(row["payload"]).decode())
'@ | docker compose exec -T airflow python -
```

- Buka tab dashboard dan terminal dengan ukuran teks yang terbaca. Gunakan hanya URL lokal dan keluaran yang bebas rahasia.
- Uji mikrofon. Pilih anggota yang akan menjelaskan bagian yang benar-benar dikerjakannya.
- Setelah rekam, cek durasi ≤5 menit, suara, dan angka yang disebut. Simpan sebagai `video-demo.mp4` atau `video-demo.link` berisi tautan video dengan akses dosen. Pembuatan dan pengujian akses video masih tugas tim.

## Sebelum mengumpulkan

- Ganti tiga template `refleksi/anggota-*.template.md` dengan berkas yang diisi masing-masing anggota dan dinamai `NIM_Nama.md`. Cantumkan bukti commit yang benar-benar milik anggota tersebut.
- Sertakan `docker-compose.yml`, `Dockerfile`, `.dockerignore`, `.env.example`, `src/`, dan `deploy/` untuk menjalankan aplikasi. Sertakan `tests/`, `README.md`, `laporan.md`, `slides.pdf`, video atau tautannya, refleksi, dan dokumentasi yang dirujuk.
- Keluarkan `.env`, `runtime/`, log lokal, volume, cache, dan virtual environment dari arsip. Uji akses tautan video dengan akun yang memiliki izin yang sama seperti dosen.
- Periksa akses dosen ke repositori GitHub kelompok. Satu anggota mengirim satu URL repositori melalui **Online text** di BRONE. [Instruksi BRONE](BRONE.txt)
