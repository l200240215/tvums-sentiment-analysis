# Helper Cloud Run lewat API v2 + Cloud Build.
# Dipakai karena perintah `gcloud run deploy` (API v1) menolak project ber-domain
# seperti ums.ac.id:api-project-123; API v2 menerima nomor project dan bekerja untuk semua project.
# Membutuhkan: PROJECT_ID, PROJECT_NUMBER, REGION.

AR_REPO="tvums"
ar_image() {  # ar_image <nama> -> path image Artifact Registry
  local proj_path="${PROJECT_ID/://}"   # domain:project -> domain/project
  echo "${REGION}-docker.pkg.dev/${proj_path}/${AR_REPO}/$1:$(date -u +%Y%m%d%H%M%S)"
}

run_api() {  # run_api <METHOD> <path setelah locations/REGION/> [json-body]
  local url="https://run.googleapis.com/v2/projects/${PROJECT_NUMBER}/locations/${REGION}/$2"
  curl -sS --fail-with-body -X "$1" -H "Authorization: Bearer $(gcloud auth print-access-token)" \
    -H "Content-Type: application/json" ${3:+-d "$3"} "$url"
}

run_wait_op() {  # tunggu long-running operation selesai
  local op res
  op="projects/${PROJECT_NUMBER}/${1#projects/*/}"   # path operasi juga harus memakai nomor project
  for _ in $(seq 1 180); do
    res=$(curl -sS -H "Authorization: Bearer $(gcloud auth print-access-token)" "https://run.googleapis.com/v2/${op}")
    if [[ $(jq -r '.done // false' <<<"$res") == "true" ]]; then
      if jq -e '.error' <<<"$res" >/dev/null; then echo "$res" >&2; return 1; fi
      return 0
    fi
    sleep 5
  done
  echo "Timeout menunggu $op" >&2; return 1
}

build_image() {  # build_image <folder> <nama> -> echo image
  local img; img=$(ar_image "$2")
  gcloud artifacts repositories describe "$AR_REPO" --location "$REGION" >/dev/null 2>&1 \
    || gcloud artifacts repositories create "$AR_REPO" --repository-format=docker --location "$REGION" \
         --description="Image pipeline TV UMS" >&2
  gcloud builds submit "$1" --tag "$img" --region "$REGION" --quiet >&2
  echo "$img"
}

run_upsert() {  # run_upsert services|jobs <nama> <json-body>
  local out; out=$(run_api PATCH "$1/$2?allowMissing=true" "$3")
  run_wait_op "$(jq -r '.name' <<<"$out")"
}

run_set_invokers() {  # run_set_invokers services|jobs <nama> <member>...
  local role=roles/run.invoker members
  members=$(printf '%s\n' "${@:3}" | jq -R . | jq -s .)
  run_api POST "$1/$2:setIamPolicy" "$(jq -n --arg r "$role" --argjson m "$members" \
    '{policy:{bindings:[{role:$r,members:$m}]}}')" >/dev/null
}

run_url() { run_api GET "services/$1" | jq -r '.uri'; }
