#!/usr/bin/env bash
# Hapus SEMUA sumber daya pipeline TV UMS (termasuk data di bucket & BigQuery). Tidak dapat dibatalkan.
set -euo pipefail
cd "$(dirname "$0")"; source config.env
LAKE_BUCKET="${LAKE_BUCKET:-tvums-lake-$(gcloud projects describe "$PROJECT_ID" --format='value(projectNumber)')}"
read -rp "Ketik nama project (${PROJECT_ID}) untuk menghapus seluruh sumber daya TV UMS: " ok
[[ "$ok" == "$PROJECT_ID" ]] || { echo "Dibatalkan."; exit 1; }
gcloud config set project "$PROJECT_ID" >/dev/null
gcloud scheduler jobs delete tvums-daily --location "$REGION" --quiet || true
gcloud workflows delete tvums-daily-pipeline --location "$REGION" --quiet || true
for s in tvums-comments-raw-to-cleaner tvums-comments-cleaned-to-bq tvums-comments-rejected-to-bq; do gcloud pubsub subscriptions delete "$s" --quiet || true; done
for t in tvums-comments-raw tvums-comments-cleaned tvums-comments-rejected; do gcloud pubsub topics delete "$t" --quiet || true; done
gcloud run services delete tvums-cleaner --region "$REGION" --quiet || true
gcloud run services delete tvums-dashboard --region "$REGION" --quiet || true
gcloud run jobs delete tvums-ingest --region "$REGION" --quiet || true
bq rm -r -f -d "${PROJECT_ID}:tvums_lake" || true
bq rm -r -f -d "${PROJECT_ID}:tvums_serving" || true
gcloud storage rm -r "gs://${LAKE_BUCKET}" --quiet || true
gcloud secrets delete youtube-api-key --quiet || true
echo "Selesai. Service account tvums-* dibiarkan; hapus manual bila perlu."
