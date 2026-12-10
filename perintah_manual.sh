# Perintah jalur manual panduan "Pipeline analisis sentimen TV UMS di Google Cloud".
# JANGAN menjalankan file ini sekaligus. Salin dan tempel per blok ke Cloud Shell, lalu periksa hasilnya
# sesuai bagian "Cek hasil" di panduan sebelum lanjut.

# ===== P4. Unggah dan ekstrak kode
unzip -o tvums-gcp.zip
cd ~/tvums-gcp

# ===== P5. Simpan variabel (ganti PROJECT-ID-ANDA)
cat > ~/tvums-vars.sh <<'EOF'
export PROJECT_ID="isi-project-id-anda"
export REGION="asia-southeast2"
export PROJECT_NUMBER=$(gcloud projects describe $PROJECT_ID --format='value(projectNumber)')
export BUCKET="tvums-lake-$PROJECT_NUMBER"
export SA_PIPE="tvums-pipeline@$PROJECT_ID.iam.gserviceaccount.com"
export SA_CLEAN="tvums-cleaner@$PROJECT_ID.iam.gserviceaccount.com"
export SA_INVOKE="tvums-invoker@$PROJECT_ID.iam.gserviceaccount.com"
export PUBSUB_SA="service-$PROJECT_NUMBER@gcp-sa-pubsub.iam.gserviceaccount.com"
export BUILD_SA="$PROJECT_NUMBER-compute@developer.gserviceaccount.com"
gcloud config set project $PROJECT_ID
EOF
sed -i "s/isi-project-id-anda/PROJECT-ID-ANDA/" ~/tvums-vars.sh
source ~/tvums-vars.sh
echo $PROJECT_ID $PROJECT_NUMBER $BUCKET

# Setiap membuka Cloud Shell baru:
# cd ~/tvums-gcp && source ~/tvums-vars.sh

# ===== L1. Aktifkan API layanan
# L1.1 Aktifkan 14 API sekaligus (±1–2 menit):
gcloud services enable run.googleapis.com cloudbuild.googleapis.com \
  artifactregistry.googleapis.com pubsub.googleapis.com bigquery.googleapis.com \
  storage.googleapis.com workflows.googleapis.com workflowexecutions.googleapis.com \
  cloudscheduler.googleapis.com secretmanager.googleapis.com iam.googleapis.com \
  youtube.googleapis.com logging.googleapis.com apikeys.googleapis.com

# ===== L2. Buat service account (identitas mesin)
# L2.1 Buat tiga SA:
gcloud iam service-accounts create tvums-pipeline --display-name="Pipeline TV UMS"
gcloud iam service-accounts create tvums-cleaner --display-name="Pembersih stream"
gcloud iam service-accounts create tvums-invoker --display-name="Pemicu Pub/Sub & Scheduler"

# L2.2 Izinkan Cloud Build (yang membangun container) memakai SA default compute:
gcloud projects add-iam-policy-binding $PROJECT_ID --member=serviceAccount:$BUILD_SA \
  --role=roles/run.builder --condition=None

# ===== L3. Buat data lake di Cloud Storage
# L3.1 Buat bucket di Jakarta:
gcloud storage buckets create gs://$BUCKET --location=$REGION --uniform-bucket-level-access

# L3.2 Pasang aturan hapus otomatis bronze setelah 180 hari:
echo '{"rule":[{"action":{"type":"Delete"},"condition":{"age":180,"matchesPrefix":["bronze/"]}}]}' > lifecycle.json
gcloud storage buckets update gs://$BUCKET --lifecycle-file=lifecycle.json

# L3.3 Beri SA pipeline hak tulis dan hak membaca metadata bucket:
gcloud storage buckets add-iam-policy-binding gs://$BUCKET --member=serviceAccount:$SA_PIPE --role=roles/storage.objectAdmin
gcloud storage buckets add-iam-policy-binding gs://$BUCKET --member=serviceAccount:$SA_PIPE --role=roles/storage.legacyBucketReader

# ===== L4. Buat API key YouTube dan simpan di Secret Manager
# L4.1 Buat key lewat Console (klik): APIs & Services > Credentials > + Create credentials > API key. Pada jendela yang muncul klik Edit API key > API restrictions > Restrict key > centang YouTube Data API v3 > Save. Kembali ke daftar, klik Show key, lalu salin.

# L4.2 Simpan key ke Secret Manager. Tempel key saat diminta lalu tekan Enter; key tidak tampil di layar dan tidak tersimpan di riwayat terminal:
read -rsp "Tempel API key: " YT_KEY; echo
printf '%s' "$YT_KEY" | gcloud secrets create youtube-api-key --replication-policy=automatic --data-file=-
unset YT_KEY

# L4.3 Izinkan SA pipeline membaca secret:
gcloud secrets add-iam-policy-binding youtube-api-key --member=serviceAccount:$SA_PIPE \
  --role=roles/secretmanager.secretAccessor

# ===== L5. Siapkan BigQuery: dataset, tabel, procedure, view, kamus
# L5.1 Buat dua dataset:
bq --location=$REGION mk --dataset $PROJECT_ID:tvums_lake
bq --location=$REGION mk --dataset $PROJECT_ID:tvums_serving

# L5.2 Jalankan tiga file SQL berurutan (tabel, procedure, view):
for f in bigquery/10_tables.sql bigquery/30_procedures.sql bigquery/40_views.sql; do
  echo "== $f"
  sed -e "s/__PROJECT__/$PROJECT_ID/g" -e "s/__BUCKET__/$BUCKET/g" $f \
    | bq --location=$REGION query --use_legacy_sql=false --quiet > /dev/null
done

# L5.3 Muat kamus sentimen (11 positif, 9 negatif, kata negasi):
bq --location=$REGION load --replace --source_format=CSV --skip_leading_rows=1 \
  $PROJECT_ID:tvums_lake.lexicon bigquery/lexicon.csv term:STRING,kind:STRING,polarity:INTEGER

# L5.4 Beri hak BigQuery ke SA pipeline dan agen Pub/Sub:
gcloud projects add-iam-policy-binding $PROJECT_ID --member=serviceAccount:$SA_PIPE --role=roles/bigquery.jobUser --condition=None
gcloud projects add-iam-policy-binding $PROJECT_ID --member=serviceAccount:$SA_PIPE --role=roles/bigquery.dataEditor --condition=None
gcloud projects add-iam-policy-binding $PROJECT_ID --member=serviceAccount:$PUBSUB_SA --role=roles/bigquery.dataEditor --condition=None

# ===== L6. Buat antrean pesan Pub/Sub
# L6.1 Buat tiga topik dengan retensi 7 hari:
gcloud pubsub topics create tvums-comments-raw --message-retention-duration=7d
gcloud pubsub topics create tvums-comments-cleaned --message-retention-duration=7d
gcloud pubsub topics create tvums-comments-rejected --message-retention-duration=7d

# L6.2 Atur siapa boleh mengirim ke topik mana:
gcloud pubsub topics add-iam-policy-binding tvums-comments-raw --member=serviceAccount:$SA_PIPE --role=roles/pubsub.publisher
gcloud pubsub topics add-iam-policy-binding tvums-comments-cleaned --member=serviceAccount:$SA_CLEAN --role=roles/pubsub.publisher
gcloud pubsub topics add-iam-policy-binding tvums-comments-rejected --member=serviceAccount:$SA_CLEAN --role=roles/pubsub.publisher
gcloud projects add-iam-policy-binding $PROJECT_ID --member=serviceAccount:$SA_PIPE --role=roles/pubsub.viewer --condition=None

# L6.3 Sambungkan topik cleaned dan rejected ke tabel BigQuery:
gcloud pubsub subscriptions create tvums-comments-cleaned-to-bq --topic=tvums-comments-cleaned \
  --bigquery-table=$PROJECT_ID.tvums_lake.comments_cleaned --use-table-schema --drop-unknown-fields
gcloud pubsub subscriptions create tvums-comments-rejected-to-bq --topic=tvums-comments-rejected \
  --bigquery-table=$PROJECT_ID.tvums_lake.comments_rejected --use-table-schema --drop-unknown-fields

# ===== L7. Deploy pembersih stream tvums-cleaner (Cloud Run service)
# L7.1 Bangun dan deploy (±3–4 menit; jawab Y bila ditanya membuat repository Artifact Registry):
gcloud run deploy tvums-cleaner --source cleaner --region $REGION \
  --service-account $SA_CLEAN --no-allow-unauthenticated \
  --set-env-vars PROJECT_ID=$PROJECT_ID --concurrency 20 --max-instances 3 --memory 512Mi --quiet

# L7.2 Simpan URL-nya lalu izinkan hanya SA invoker memanggil service:
export CLEANER_URL=$(gcloud run services describe tvums-cleaner --region $REGION --format='value(status.url)')
echo $CLEANER_URL
gcloud run services add-iam-policy-binding tvums-cleaner --region $REGION \
  --member=serviceAccount:$SA_INVOKE --role=roles/run.invoker
gcloud iam service-accounts add-iam-policy-binding $SA_INVOKE \
  --member=serviceAccount:$PUBSUB_SA --role=roles/iam.serviceAccountTokenCreator

# L7.3 Buat push subscription raw ke pembersih:
gcloud pubsub subscriptions create tvums-comments-raw-to-cleaner --topic=tvums-comments-raw \
  --push-endpoint=$CLEANER_URL/pubsub --push-auth-service-account=$SA_INVOKE \
  --ack-deadline=60 --min-retry-delay=10s --max-retry-delay=120s

# ===== L8. Deploy pengambil komentar tvums-ingest (Cloud Run job) dan uji sekali
# L8.1 Bangun dan deploy job (±3–4 menit):
gcloud run jobs deploy tvums-ingest --source ingest --region $REGION \
  --service-account $SA_PIPE --max-retries 0 --task-timeout 3600 --memory 1Gi \
  --set-env-vars LAKE_BUCKET=$BUCKET,PROJECT_ID=$PROJECT_ID,SOURCE=youtube_api,CHANNEL_HANDLE=@tvums,MAX_VIDEOS=80,MAX_COMMENTS_PER_VIDEO=50,COMMENT_ORDER=relevance,RUN_ID=manual \
  --set-secrets YOUTUBE_API_KEY=youtube-api-key:latest --quiet

# L8.2 Beri SA pipeline hak menjalankan job dan menulis log:
gcloud projects add-iam-policy-binding $PROJECT_ID --member=serviceAccount:$SA_PIPE --role=roles/run.developer --condition=None
gcloud projects add-iam-policy-binding $PROJECT_ID --member=serviceAccount:$SA_PIPE --role=roles/logging.logWriter --condition=None
gcloud iam service-accounts add-iam-policy-binding $SA_PIPE --member=serviceAccount:$SA_PIPE --role=roles/iam.serviceAccountUser

# L8.3 Uji: ambil komentar sekali dengan run_id uji1, lalu baca ringkasannya (±1–2 menit):
gcloud run jobs execute tvums-ingest --region $REGION --args=ingest --update-env-vars=RUN_ID=uji1 --wait
gcloud storage cat gs://$BUCKET/bronze/summary/uji1/source-summary.json

# ===== L9. Pasang orkestrasi: Cloud Workflows dan Cloud Scheduler
# L9.1 Deploy workflow (jalankan di folder tvums-gcp):
gcloud workflows deploy tvums-daily-pipeline --location $REGION \
  --source workflows/tvums_pipeline.yaml --service-account $SA_PIPE \
  --set-env-vars LAKE_BUCKET=$BUCKET,BQ_LOCATION=$REGION

# L9.2 Izinkan SA invoker memicu workflow, lalu buat jadwal harian:
gcloud projects add-iam-policy-binding $PROJECT_ID --member=serviceAccount:$SA_INVOKE --role=roles/workflows.invoker --condition=None
gcloud scheduler jobs create http tvums-daily --location $REGION \
  --schedule="0 8 * * *" --time-zone="Asia/Jakarta" \
  --uri="https://workflowexecutions.googleapis.com/v1/projects/$PROJECT_NUMBER/locations/$REGION/workflows/tvums-daily-pipeline/executions" \
  --http-method=POST --message-body='{"argument":"{}"}' \
  --oauth-service-account-email=$SA_INVOKE --attempt-deadline=180s

# ===== L10. Jalankan satu batch
gcloud workflows run tvums-daily-pipeline --location $REGION --data='{}' \
  --format='value(state,result)'

# ===== L11. Bukti N
bq --location=$REGION query --use_legacy_sql=false --format=pretty \
  "SELECT run_id, source_n AS N, raw_lines, cleaned_unique, csv_total, serving_total, status
   FROM $PROJECT_ID.tvums_serving.tvums_run_audit ORDER BY verified_at DESC LIMIT 3"
gcloud storage ls gs://$BUCKET/runs/
gcloud storage cat $(gcloud storage ls gs://$BUCKET/runs/ | tail -1)result.json

# ===== Pembersihan (hapus permanen!)
gcloud scheduler jobs delete tvums-daily --location $REGION --quiet
gcloud workflows delete tvums-daily-pipeline --location $REGION --quiet
gcloud pubsub subscriptions delete tvums-comments-raw-to-cleaner tvums-comments-cleaned-to-bq tvums-comments-rejected-to-bq
gcloud pubsub topics delete tvums-comments-raw tvums-comments-cleaned tvums-comments-rejected
gcloud run services delete tvums-cleaner --region $REGION --quiet
gcloud run jobs delete tvums-ingest --region $REGION --quiet
bq rm -r -f -d $PROJECT_ID:tvums_lake
bq rm -r -f -d $PROJECT_ID:tvums_serving
gcloud storage rm -r gs://$BUCKET
gcloud secrets delete youtube-api-key --quiet
gcloud artifacts repositories delete cloud-run-source-deploy --location $REGION --quiet
for sa in tvums-pipeline tvums-cleaner tvums-invoker; do
  gcloud iam service-accounts delete $sa@$PROJECT_ID.iam.gserviceaccount.com --quiet
done
