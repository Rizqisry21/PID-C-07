# Git dan kolaborasi AquaGuard

## Commit awal yang diusulkan

`chore: establish AquaGuard submission baseline`

Usulan mencakup aplikasi, Compose, konfigurasi, tes, dokumen resmi dan proyek, slide, bukti visual, serta tiga template refleksi. Setelah izin commit diberikan, penanggung jawab baseline memeriksa identitas Git sendiri dan meninjau `git add --dry-run -- .`. Setelah staging, tinjau `git diff --cached --stat` dan `git diff --cached --check`. Commit baseline mencatat penyusunan proyek. Bukti kontribusi individu berasal dari pekerjaan yang benar-benar dikerjakan setiap anggota.

## Alur tiga anggota

| Anggota | Area usulan |
| --- | --- |
| 1 | Simulator, ingest, dan streaming |
| 2 | Raw storage, ETL, kualitas, dan warehouse |
| 3 | Compose, integrasi, dan dashboard |

1. Koordinator mengonfirmasi nomor kelompok, nama repositori, dan visibilitas. Setelah izin publikasi, siapkan satu repositori kelompok, tambahkan akses tim, hubungkan `origin`, lalu publikasikan `main`.
2. Setiap anggota memakai akun dan identitas Git asli. Buat branch tugas dari `main`, commit perubahan sendiri, lalu ajukan PR yang menyebutkan perubahan dan hasil uji. Anggota lain meninjau. Gunakan metode merge yang mempertahankan commit penulis.
3. Setiap anggota menautkan commit atau PR terkait pada `refleksi/NIM_Nama.md`. Tim memeriksa berkas wajib dan akses video dari clone bersih.
4. Koordinator memastikan dosen memiliki akses. Satu anggota memasukkan satu URL GitHub di BRONE **Online text**. [Ketentuan BRONE](BRONE.txt) ? [Checklist pengumpulan](COMPLIANCE.md#checklist-penyerahan)

Folder memakai nama sementara `AquaGuard` sampai nomor kelompok dikonfirmasi.
