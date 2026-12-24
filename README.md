# CBT Batch FFmpeg Merge Worker

Worker gratis berbasis GitHub Actions untuk menyatukan rekaman ujian multi-potongan (`Gapless Stream`) di Google Drive menjadi **1 file utuh** tanpa membebani shared hosting.

## Fitur Utama
- **FFmpeg 2-Tier:** Stream Copy (`-c copy`) secepat kilat, otomatis fallback ke transcode MP4 (`H.264/AAC`) bila resolusi/codec antar potongan berbeda.
- **Anti-Timeout:** Berjalan di runner Linux GitHub (2 vCPU, 7 GB RAM, 14 GB SSD, batas hingga 5,5 jam/batch).
- **Aman (0% Data Hilang):** File potongan lama di Google Drive **hanya** dihapus oleh server CBT setelah file utuh baru terverifikasi `size > 0` dan tidak `trashed`.
- **Progres Real-Time:** Mengirim status tahap & persentase tiap siswa langsung ke modal **Antrian Penyatuan Massal** di halaman Status Ujian.

## Setup 3 Langkah
1. Pastikan file workflow berada di `.github/workflows/merge.yml` (salin dari `workflow-template/merge.yml` bila token API tidak memiliki scope `workflow`).
2. Di repo ini, buka **Settings → Secrets and variables → Actions → New repository secret**:
   - Name: `CBT_WEBHOOK_SECRET`
   - Value: salin dari menu **Pengaturan → Penyimpanan Rekaman → Worker Penyatuan Massal** di dashboard admin CBT.
3. Aktifkan switch **Aktifkan Worker**, simpan, klik **Uji Koneksi GitHub**, lalu gunakan tombol **Satukan Massal** di halaman **Status Ujian**.
