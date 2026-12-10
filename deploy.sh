#!/usr/bin/env bash
# Deploy pipeline analitik sentimen TV UMS ke Google Cloud.
# Jalankan di Cloud Shell dari folder ini:   bash deploy.sh
# Skrip idempoten: aman dijalankan ulang (sumber daya yang sudah ada diperbarui/dilewati).
set -euo pipefail
cd "$(dirname "$0")"

[[ -f config.env ]] || { echo "Salin config.env.example menjadi config.env lalu isi PROJECT_ID"; exit 1; }
# shellcheck disable=SC1091
source config.env
[[ "$PROJECT_ID" != "isi-project-id-anda" ]] || { echo "PROJECT_ID di config.env belum diisi"; exit 1; }

step() { printf '\n\033[1;32m== %s\033[0m\n' "$*"; }
gcloud config set project "$PROJECT_ID" >/dev/null
PROJECT_NUMBER=$(gcloud projects describe "$PROJECT_ID" --format='value(projectNumber)')

# Project ber-domain (contoh: ums.ac.id:api-project-123) memakai email SA <nama>@api-project-123.ums.ac.id.iam...
if [[ "$PROJECT_ID" == *:* ]]; then SA_DOMAIN="${PROJECT_ID#*:}.${PROJECT_ID%%:*}"; else SA_DOMAIN="$PROJECT_ID"; fi
sa_email() { echo "$1@${SA_DOMAIN}.iam.gserviceaccount.com"; }
SA_PIPE=$(sa_email tvums-pipeline)
SA_CLEAN=$(sa_email tvums-cleaner)
SA_DASH=$(sa_email tvums-dashboard)
SA_INVOKE=$(sa_email tvums-invoker)
# Nama bucket tidak boleh memuat ':'; default memakai nomor project.
LAKE_BUCKET="${LAKE_BUCKET:-tvums-lake-${PROJECT_NUMBER}}"
PUBSUB_AGENT="service-${PROJECT_NUMBER}@gcp-sa-pubsub.iam.gserviceaccount.com"
BUILD_SA="${PROJECT_NUMBER}-compute@developer.gserviceaccount.com"

proj_role() {  # dengan retry: API IAM membatasi laju baca/tulis policy (HTTP 429)
  for i in 1 2 3 4 5 6; do
    gcloud projects add-iam-policy-binding "$PROJECT_ID" --member="$1" --role="$2" --condition=None --quiet >/dev/null 2>/tmp/tvums-iam.err && { sleep 2; return 0; }
    echo "  (IAM sibuk, coba lagi dalam $((i*10)) detik)"; sleep $((i*10))
  done
  cat /tmp/tvums-iam.err; return 1
}
render_sql() { sed -e "s/__PROJECT__/${PROJECT_ID}/g" -e "s/__BUCKET__/${LAKE_BUCKET}/g" "$1"; }

# ---------------------------------------------------------------------------
step "1/10 Mengaktifkan API"
gcloud services enable run.googleapis.com cloudbuild.googleapis.com artifactregistry.googleapis.com \
  pubsub.googleapis.com bigquery.googleapis.com storage.googleapis.com workflows.googleapis.com \
  workflowexecutions.googleapis.com cloudscheduler.googleapis.com secretmanager.googleapis.com \
  iam.googleapis.com youtube.googleapis.com logging.googleapis.com

# ---------------------------------------------------------------------------
step "2/10 Service account"
for sa in tvums-pipeline:"Pipeline TV UMS (ingest + Workflows)" tvums-cleaner:"Pembersih stream TV UMS" \
          tvums-dashboard:"Dashboard TV UMS (baca BigQuery)" tvums-invoker:"Pemicu Pub/Sub push & Scheduler"; do
  name=${sa%%:*}; desc=${sa#*:}
  gcloud iam service-accounts describe "$(sa_email "$name")" >/dev/null 2>&1 \
    || gcloud iam service-accounts create "$name" --display-name="$desc"
done
# Project baru: build --source memakai compute default SA dan butuh peran builder.
proj_role "serviceAccount:${BUILD_SA}" roles/run.builder || true

# ---------------------------------------------------------------------------
step "3/10 Data lake Cloud Storage: gs://${LAKE_BUCKET}"
gcloud storage buckets describe "gs://${LAKE_BUCKET}" >/dev/null 2>&1 \
  || gcloud storage buckets create "gs://${LAKE_BUCKET}" --location="$BQ_LOCATION" --uniform-bucket-level-access
cat > /tmp/tvums-lifecycle.json <<EOF
{"rule":[{"action":{"type":"Delete"},"condition":{"age":${BRONZE_RETENTION_DAYS},"matchesPrefix":["bronze/"]}}]}
EOF
gcloud storage buckets update "gs://${LAKE_BUCKET}" --lifecycle-file=/tmp/tvums-lifecycle.json
gcloud storage buckets add-iam-policy-binding "gs://${LAKE_BUCKET}" \
  --member="serviceAccount:${SA_PIPE}" --role=roles/storage.objectAdmin >/dev/null
gcloud storage buckets add-iam-policy-binding "gs://${LAKE_BUCKET}" \
  --member="serviceAccount:${SA_PIPE}" --role=roles/storage.legacyBucketReader >/dev/null

# ---------------------------------------------------------------------------
if [[ "$SOURCE" == "youtube_api" ]]; then
  step "4/10 Secret Manager: youtube-api-key"
  if ! gcloud secrets describe youtube-api-key >/dev/null 2>&1; then
    if [[ "${AUTO_CREATE_API_KEY:-false}" == "true" ]]; then
      # Buat API key yang dibatasi hanya untuk YouTube Data API v3 dan simpan langsung ke
      # Secret Manager tanpa pernah ditampilkan di layar/log.
      gcloud services enable apikeys.googleapis.com
      KEY_NAME=$(gcloud services api-keys create --display-name="tvums-youtube-ingest" \
        --api-target=service=youtube.googleapis.com --format='value(response.name)' 2>/dev/null | tail -1)
      gcloud services api-keys get-key-string "$KEY_NAME" --format='value(keyString)' \
        | tr -d '\n' | gcloud secrets create youtube-api-key --replication-policy=automatic --data-file=-
    else
      echo "Buat API key di Console > APIs & Services > Credentials (batasi ke YouTube Data API v3)."
      read -rsp "Tempel YouTube API key (tidak ditampilkan): " YT_KEY; echo
      printf '%s' "$YT_KEY" | gcloud secrets create youtube-api-key --replication-policy=automatic --data-file=-
      unset YT_KEY
    fi
  fi
  gcloud secrets add-iam-policy-binding youtube-api-key \
    --member="serviceAccount:${SA_PIPE}" --role=roles/secretmanager.secretAccessor >/dev/null
else
  step "4/10 SOURCE=${SOURCE}: tanpa API key"
fi

# ---------------------------------------------------------------------------
step "5/10 BigQuery: dataset, tabel, procedure, view, kamus"
for ds in tvums_lake tvums_serving; do
  bq --location="$BQ_LOCATION" show --dataset "${PROJECT_ID}:${ds}" >/dev/null 2>&1 \
    || bq --location="$BQ_LOCATION" mk --dataset --description="TV UMS ${ds}" "${PROJECT_ID}:${ds}"
done
for f in bigquery/10_tables.sql bigquery/30_procedures.sql bigquery/40_views.sql; do
  echo "  -> $f"
  render_sql "$f" | bq --location="$BQ_LOCATION" query --use_legacy_sql=false --quiet >/dev/null
done
bq --location="$BQ_LOCATION" load --replace --source_format=CSV --skip_leading_rows=1 \
  "${PROJECT_ID}:tvums_lake.lexicon" bigquery/lexicon.csv term:STRING,kind:STRING,polarity:INTEGER

proj_role "serviceAccount:${SA_PIPE}" roles/bigquery.jobUser
proj_role "serviceAccount:${SA_PIPE}" roles/bigquery.dataEditor
proj_role "serviceAccount:${SA_DASH}" roles/bigquery.jobUser
proj_role "serviceAccount:${SA_DASH}" roles/bigquery.dataViewer
# Pub/Sub menulis langsung ke tabel staging lewat BigQuery subscription.
proj_role "serviceAccount:${PUBSUB_AGENT}" roles/bigquery.dataEditor

# ---------------------------------------------------------------------------
step "6/10 Pub/Sub: topik raw, cleaned, rejected"
for t in tvums-comments-raw tvums-comments-cleaned tvums-comments-rejected; do
  gcloud pubsub topics describe "$t" >/dev/null 2>&1 \
    || gcloud pubsub topics create "$t" --message-retention-duration=7d
done
gcloud pubsub topics add-iam-policy-binding tvums-comments-raw \
  --member="serviceAccount:${SA_PIPE}" --role=roles/pubsub.publisher >/dev/null
for t in tvums-comments-cleaned tvums-comments-rejected; do
  gcloud pubsub topics add-iam-policy-binding "$t" \
    --member="serviceAccount:${SA_CLEAN}" --role=roles/pubsub.publisher >/dev/null
done
proj_role "serviceAccount:${SA_PIPE}" roles/pubsub.viewer
gcloud pubsub subscriptions describe tvums-comments-cleaned-to-bq >/dev/null 2>&1 \
  || gcloud pubsub subscriptions create tvums-comments-cleaned-to-bq --topic=tvums-comments-cleaned \
       --bigquery-table="${PROJECT_ID}.tvums_lake.comments_cleaned" --use-table-schema --drop-unknown-fields
gcloud pubsub subscriptions describe tvums-comments-rejected-to-bq >/dev/null 2>&1 \
  || gcloud pubsub subscriptions create tvums-comments-rejected-to-bq --topic=tvums-comments-rejected \
       --bigquery-table="${PROJECT_ID}.tvums_lake.comments_rejected" --use-table-schema --drop-unknown-fields

# ---------------------------------------------------------------------------
step "7/10 Cloud Run service tvums-cleaner (pembersih stream)"
# shellcheck disable=SC1091
source lib_cloudrun.sh
IMG_CLEAN=$(build_image cleaner tvums-cleaner)
run_upsert services tvums-cleaner "$(jq -n --arg img "$IMG_CLEAN" --arg sa "$SA_CLEAN" --arg p "$PROJECT_ID" '{
  ingress: "INGRESS_TRAFFIC_ALL",
  template: {serviceAccount: $sa, maxInstanceRequestConcurrency: 20,
    scaling: {minInstanceCount: 0, maxInstanceCount: 3},
    containers: [{image: $img, env: [{name: "PROJECT_ID", value: $p}],
                  resources: {limits: {cpu: "1", memory: "512Mi"}}}]}}')"
CLEANER_URL=$(run_url tvums-cleaner)
run_set_invokers services tvums-cleaner "serviceAccount:${SA_INVOKE}"
gcloud iam service-accounts add-iam-policy-binding "$SA_INVOKE" \
  --member="serviceAccount:${PUBSUB_AGENT}" --role=roles/iam.serviceAccountTokenCreator >/dev/null
if gcloud pubsub subscriptions describe tvums-comments-raw-to-cleaner >/dev/null 2>&1; then
  gcloud pubsub subscriptions update tvums-comments-raw-to-cleaner \
    --push-endpoint="${CLEANER_URL}/pubsub" --push-auth-service-account="$SA_INVOKE"
else
  gcloud pubsub subscriptions create tvums-comments-raw-to-cleaner --topic=tvums-comments-raw \
    --push-endpoint="${CLEANER_URL}/pubsub" --push-auth-service-account="$SA_INVOKE" \
    --ack-deadline=60 --min-retry-delay=10s --max-retry-delay=120s
fi

# ---------------------------------------------------------------------------
step "8/10 Cloud Run job tvums-ingest"
IMG_INGEST=$(build_image ingest tvums-ingest)
JOB_ENV=$(jq -n --arg b "$LAKE_BUCKET" --arg p "$PROJECT_ID" --arg s "$SOURCE" --arg c "$CHANNEL_HANDLE" \
  --arg mv "$MAX_VIDEOS" --arg mc "$MAX_COMMENTS_PER_VIDEO" --arg o "$COMMENT_ORDER" '[
  {name:"LAKE_BUCKET",value:$b},{name:"PROJECT_ID",value:$p},{name:"SOURCE",value:$s},
  {name:"CHANNEL_HANDLE",value:$c},{name:"MAX_VIDEOS",value:$mv},{name:"MAX_COMMENTS_PER_VIDEO",value:$mc},
  {name:"COMMENT_ORDER",value:$o},{name:"RUN_ID",value:"manual"}]')
if [[ "$SOURCE" == "youtube_api" ]]; then
  JOB_ENV=$(jq '. + [{name:"YOUTUBE_API_KEY",valueSource:{secretKeyRef:{secret:"youtube-api-key",version:"latest"}}}]' <<<"$JOB_ENV")
fi
run_upsert jobs tvums-ingest "$(jq -n --arg img "$IMG_INGEST" --arg sa "$SA_PIPE" --argjson env "$JOB_ENV" '{
  template: {taskCount: 1, template: {serviceAccount: $sa, maxRetries: 0, timeout: "3600s",
    containers: [{image: $img, env: $env, resources: {limits: {cpu: "1", memory: "1Gi"}}}]}}}')"
proj_role "serviceAccount:${SA_PIPE}" roles/run.developer
gcloud iam service-accounts add-iam-policy-binding "$SA_PIPE" \
  --member="serviceAccount:${SA_PIPE}" --role=roles/iam.serviceAccountUser >/dev/null
proj_role "serviceAccount:${SA_PIPE}" roles/logging.logWriter

# ---------------------------------------------------------------------------
step "9/10 Dashboard"
# Dashboard utama dibuat di Looker Studio (lihat modul). Dashboard Cloud Run bersifat opsional:
# isi DEPLOY_DASHBOARD="true" di config.env bila tetap ingin memasangnya.
DASHBOARD_URL=""
if [[ "${DEPLOY_DASHBOARD:-false}" == "true" ]]; then
  IMG_DASH=$(build_image dashboard tvums-dashboard)
  run_upsert services tvums-dashboard "$(jq -n --arg img "$IMG_DASH" --arg sa "$SA_DASH" --arg p "$PROJECT_ID" --arg l "$BQ_LOCATION" '{
    ingress: "INGRESS_TRAFFIC_ALL",
    template: {serviceAccount: $sa, scaling: {minInstanceCount: 0, maxInstanceCount: 2},
      containers: [{image: $img, env: [{name:"PROJECT_ID",value:$p},{name:"BQ_LOCATION",value:$l}],
                    resources: {limits: {cpu: "1", memory: "512Mi"}}}]}}')"
  DASHBOARD_URL=$(run_url tvums-dashboard)
  DASH_MEMBERS=("serviceAccount:${SA_PIPE}")
  [[ "$DASHBOARD_PUBLIC" == "true" ]] && DASH_MEMBERS+=("allUsers")
  run_set_invokers services tvums-dashboard "${DASH_MEMBERS[@]}"
else
  echo "Dilewati: dashboard dibuat di Looker Studio dari dataset tvums_serving."
fi

# ---------------------------------------------------------------------------
step "10/10 Cloud Workflows + Cloud Scheduler"
gcloud workflows deploy tvums-daily-pipeline --location "$REGION" \
  --source workflows/tvums_pipeline.yaml --service-account "$SA_PIPE" \
  --set-env-vars "LAKE_BUCKET=${LAKE_BUCKET},BQ_LOCATION=${BQ_LOCATION},DASHBOARD_URL=${DASHBOARD_URL}"
proj_role "serviceAccount:${SA_INVOKE}" roles/workflows.invoker
WF_URI="https://workflowexecutions.googleapis.com/v1/projects/${PROJECT_NUMBER}/locations/${REGION}/workflows/tvums-daily-pipeline/executions"
if gcloud scheduler jobs describe tvums-daily --location "$REGION" >/dev/null 2>&1; then
  gcloud scheduler jobs update http tvums-daily --location "$REGION" --schedule="$SCHEDULE" \
    --time-zone="$TIME_ZONE" --uri="$WF_URI" --http-method=POST --message-body='{"argument":"{}"}' \
    --oauth-service-account-email="$SA_INVOKE"
else
  gcloud scheduler jobs create http tvums-daily --location "$REGION" --schedule="$SCHEDULE" \
    --time-zone="$TIME_ZONE" --uri="$WF_URI" --http-method=POST --message-body='{"argument":"{}"}' \
    --oauth-service-account-email="$SA_INVOKE" \
    --attempt-deadline=180s --description="Pipeline sentimen TV UMS harian (08.00 WIB)"
fi

cat <<EOF

Selesai. Ringkasan:
  Data lake   : gs://${LAKE_BUCKET}
  BigQuery    : ${PROJECT_ID}.tvums_lake, ${PROJECT_ID}.tvums_serving
  Dashboard   : ${DASHBOARD_URL:-Looker Studio (sumber data: tvums_serving.v_sentiment_daily)}
  Workflow    : tvums-daily-pipeline (${REGION}), jadwal "${SCHEDULE}" ${TIME_ZONE}

Uji satu run sekarang:   bash run_now.sh
EOF
