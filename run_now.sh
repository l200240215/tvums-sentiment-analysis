#!/usr/bin/env bash
# Jalankan satu batch sekarang (tanpa menunggu jadwal 08.00 WIB) dan tampilkan hasilnya.
#   bash run_now.sh               -> run_id dari waktu sekarang (UTC)
#   bash run_now.sh 20261125T010000 -> jalankan ulang batch tertentu (idempoten)
set -euo pipefail
cd "$(dirname "$0")"; source config.env
LAKE_BUCKET="${LAKE_BUCKET:-tvums-lake-$(gcloud projects describe "$PROJECT_ID" --format='value(projectNumber)')}"
ARG='{}'; [[ $# -ge 1 ]] && ARG="{\"run_id\":\"$1\"}"
echo "Menjalankan workflow tvums-daily-pipeline ... (sekitar 5-10 menit)"
gcloud workflows run tvums-daily-pipeline --location "$REGION" --project "$PROJECT_ID" --data="$ARG" \
  --format='value(state,result,error.payload)'
echo
echo "Riwayat rekonsiliasi terakhir:"
bq --location="$BQ_LOCATION" query --use_legacy_sql=false --format=pretty \
  "SELECT run_id, source_n AS N, raw_lines, cleaned_unique, csv_total, serving_total, status, verified_at
   FROM \`${PROJECT_ID}.tvums_serving.tvums_run_audit\` ORDER BY verified_at DESC LIMIT 5"
echo "Dashboard: buka laporan Looker Studio Anda (sumber data tvums_serving.v_sentiment_daily)."
