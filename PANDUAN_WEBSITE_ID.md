# Panduan menjalankan website Analisis Sentimen TV UMS

## Isi proyek
Website dashboard Flask untuk menampilkan ringkasan analisis sentimen komentar YouTube kanal TV UMS. Dashboard memiliki KPI jumlah komentar/video, persentase positif-netral-negatif, tren bulanan, filter video/tanggal, daftar video, kualitas data, dan audit rekonsiliasi.

Pipeline cloud pada proyek ini menggunakan Google Cloud Platform: Cloud Scheduler, Workflows, Cloud Run, Pub/Sub, Cloud Storage, dan BigQuery.

## Menjalankan demo lokal (Windows)
1. Ekstrak folder `tvums-gcp` ke lokasi yang mudah ditemukan.
2. Pastikan Python 3.10 atau lebih baru terpasang.
3. Buka folder `tvums-gcp` di VS Code.
4. Buka Terminal > New Terminal.
5. Jalankan:
   ```powershell
   py -m venv .venv
   .\.venv\Scripts\Activate.ps1
   python -m pip install --upgrade pip
   pip install -r dashboard/requirements-local.txt
   $env:DATA_BACKEND="sample"
   python dashboard/app.py
   ```
6. Buka `http://127.0.0.1:8080` di browser.
7. Untuk menghentikan server, tekan `Ctrl+C` di terminal.

Jika PowerShell memblokir aktivasi environment, jalankan:
```powershell
Set-ExecutionPolicy -Scope Process -ExecutionPolicy Bypass
.\.venv\Scripts\Activate.ps1
```

## Catatan penting tentang data demo
File `dashboard/sample_data.json` dibuat dari generator data sintetis yang disertakan di proyek. Itu hanya untuk menguji website dan alur analisis; bukan komentar asli TV UMS dan bukan hasil penelitian faktual. Jangan menyajikannya sebagai temuan kanal TV UMS.

Untuk membuat ulang demo sintetis:
```powershell
python local/make_synthetic.py local/data/comments.jsonl local/data/source-summary.json
python local/run_local.py local/data/comments.jsonl local/data/source-summary.json local/out
Copy-Item local/out/sample_data.json dashboard/sample_data.json -Force
```

## Menjalankan tes
Setelah dependensi terpasang:
```powershell
$env:PYTHONPATH="dashboard"
python -m unittest discover -s tests -v
```

## Deploy ke Google Cloud
Deployment cloud bukan sekadar menjalankan website lokal. Dibutuhkan Google Cloud Project, billing aktif, hak akses yang sesuai, aktivasi API layanan, dan YouTube Data API key yang disimpan melalui Secret Manager. Baca `README.md`, `config.env.example`, lalu ikuti `deploy.sh` dari Google Cloud Shell. Periksa dan sesuaikan konfigurasi sebelum menjalankan deployment karena layanan cloud dapat menimbulkan biaya.

## Metode analisis sentimen
Proyek memakai klasifikasi berbasis kamus: token kata positif bernilai +1, kata negatif -1, kata lain 0. Kata negasi pada satu atau dua token sebelumnya membalik polaritas. Skor akhir >0 = positif, <0 = negatif, dan 0 = netral. Hasil ini perlu dievaluasi dengan label manual sebelum dijadikan kesimpulan penelitian.
