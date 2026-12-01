#!/usr/bin/env bash
#
# Guided migration of Cellar (or any S3) buckets using a Clever Cloud task application.
#
# The migration tool of this repository is deployed as a Clever Cloud "task": an application
# that runs a single command (the migration) and stops. It is first run in dry-run mode to
# show what will be copied, then for real. It can be run again at any time: only new or
# modified objects are copied, which is how you do the final synchronization before switching
# your applications to the new add-on.
#
# Usage:
#   scripts/clever-migrate.sh [setup]     Guided setup: pick add-ons, create the task, dry-run, migrate
#   scripts/clever-migrate.sh dry-run     Run a dry-run again (lists what would be copied)
#   scripts/clever-migrate.sh sync        Run the migration again (incremental: only copies changes)
#   scripts/clever-migrate.sh logs        Follow the logs of the migration task
#   scripts/clever-migrate.sh status      Show the status and configuration of the migration task
#   scripts/clever-migrate.sh cleanup     Delete the migration task application
#   scripts/clever-migrate.sh local       Guided migration run from this machine instead of a task
#                                         (needs cargo or a cellar-migration binary in the PATH)
#
# Options:
#   -a, --alias <alias>   Alias of the migration application (when several are linked)
#   -h, --help            Show this help
#
# Requirements: clever-tools (https://github.com/CleverCloud/clever-tools), jq, git.
# The aws CLI is optional: when present, it is used to list the source buckets.

set -euo pipefail

if ((BASH_VERSINFO[0] < 4)); then
  echo "This script needs bash >= 4 (on macOS: 'brew install bash', then run it with that bash)." >&2
  exit 1
fi

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"

API="https://api.clever-cloud.com/v2"
RUN_COMMAND="./target/release/cellar-migration migrate"
BUILD_FLAVOR="XL"
THREADS_PER_CPU=4
DEFAULT_THREADS=24

# vCPUs of Clever Cloud flavors, used to suggest a number of parallel transfers
flavor_cpus() {
  case "$1" in
    XS) echo 1 ;; S) echo 2 ;; M) echo 4 ;; L) echo 6 ;; XL) echo 8 ;; 2XL) echo 12 ;; 3XL) echo 16 ;; *) echo 4 ;;
  esac
}

ALIAS=""

# ---------------------------------------------------------------------------
# Output helpers
# ---------------------------------------------------------------------------

if [[ -t 1 ]]; then
  BOLD=$'\e[1m' DIM=$'\e[2m' RED=$'\e[31m' GREEN=$'\e[32m' YELLOW=$'\e[33m' BLUE=$'\e[34m' RESET=$'\e[0m'
else
  BOLD="" DIM="" RED="" GREEN="" YELLOW="" BLUE="" RESET=""
fi

title() { printf '\n%s━━ %s%s\n\n' "${BOLD}${BLUE}" "$*" "${RESET}"; }
info() { printf '%s\n' "$*"; }
hint() { printf '%s%s%s\n' "${DIM}" "$*" "${RESET}"; }
ok() { printf '%s✔ %s%s\n' "${GREEN}" "$*" "${RESET}"; }
warn() { printf '%s⚠ %s%s\n' "${YELLOW}" "$*" "${RESET}" >&2; }
fail() { printf '%s✘ %s%s\n' "${RED}" "$*" "${RESET}" >&2; exit 1; }

# ask <prompt> [default] -> prints the answer
ask() {
  local prompt="$1" default="${2:-}" answer
  if [[ -n "${default}" ]]; then
    read -r -p "${prompt} [${default}]: " answer </dev/tty
    printf '%s' "${answer:-${default}}"
  else
    while [[ -z "${answer:-}" ]]; do
      read -r -p "${prompt}: " answer </dev/tty
    done
    printf '%s' "${answer}"
  fi
}

# ask_secret <prompt> -> prints the answer (not echoed)
ask_secret() {
  local prompt="$1" answer=""
  while [[ -z "${answer}" ]]; do
    read -r -s -p "${prompt}: " answer </dev/tty
    printf '\n' >/dev/tty
  done
  printf '%s' "${answer}"
}

# confirm <prompt> [y|n] -> returns 0 for yes
confirm() {
  local prompt="$1" default="${2:-n}" answer
  local choices="y/N"
  [[ "${default}" == "y" ]] && choices="Y/n"
  read -r -p "${prompt} (${choices}): " answer </dev/tty
  answer="${answer:-${default}}"
  [[ "${answer}" =~ ^[YyOo] ]]
}

# choose <prompt> <option>... -> prints the index (0-based) of the chosen option
choose() {
  local prompt="$1"
  shift
  local options=("$@") i answer
  for i in "${!options[@]}"; do
    printf '  %s%2d)%s %s\n' "${BOLD}" "$((i + 1))" "${RESET}" "${options[$i]}" >/dev/tty
  done
  while true; do
    read -r -p "${prompt} [1-${#options[@]}]: " answer </dev/tty
    if [[ "${answer}" =~ ^[0-9]+$ ]] && ((answer >= 1 && answer <= ${#options[@]})); then
      printf '%s' "$((answer - 1))"
      return
    fi
  done
}

usage() {
  sed -n '2,/^set -euo/p' "$0" | sed -e '/^set -euo/d' -e 's/^# \{0,1\}//'
}

# ---------------------------------------------------------------------------
# Clever Cloud helpers
# ---------------------------------------------------------------------------

check_requirements() {
  local missing=()
  for cmd in clever jq git; do
    command -v "${cmd}" >/dev/null 2>&1 || missing+=("${cmd}")
  done
  if ((${#missing[@]} > 0)); then
    fail "Missing required tools: ${missing[*]}. Install clever-tools with 'npm i -g clever-tools' (see https://github.com/CleverCloud/clever-tools)."
  fi

  if ! clever profile >/dev/null 2>&1; then
    warn "You are not logged in to Clever Cloud."
    info "Run ${BOLD}clever login${RESET} and start this script again."
    exit 1
  fi

  cd "${REPO_DIR}"
  git rev-parse --is-inside-work-tree >/dev/null 2>&1 ||
    fail "${REPO_DIR} is not a git repository: clone https://github.com/CleverCloud/cellar-migration with git."
}

# Aliases of the applications linked to this repository (.clever.json)
linked_aliases() {
  [[ -f "${REPO_DIR}/.clever.json" ]] || return 0
  jq -r '.apps[]?.alias' "${REPO_DIR}/.clever.json"
}

# Select the alias of the migration application to use for the maintenance commands
select_alias() {
  [[ -n "${ALIAS}" ]] && return
  local aliases=()
  mapfile -t aliases < <(linked_aliases)
  case ${#aliases[@]} in
    0) fail "No migration application is linked to this repository. Run '$0 setup' first." ;;
    1) ALIAS="${aliases[0]}" ;;
    *) ALIAS="${aliases[$(choose "Which migration application?" "${aliases[@]}")]}" ;;
  esac
}

now_iso() { date -u +%Y-%m-%dT%H:%M:%SZ; }

# Follow the logs of the task until the migration tool prints its final status.
# Sets FOLLOW_STATUS to success, failed or interrupted, and FOLLOW_LOG to the captured logs.
follow_task_logs() {
  local since="$1"
  FOLLOW_STATUS="interrupted"
  FOLLOW_LOG="$(mktemp -t cellar-migration-logs.XXXXXX)"

  hint "Following the logs of ${ALIAS} (Ctrl+C stops following, the task keeps running)..."
  clever logs --alias "${ALIAS}" --since "${since}" --strip-ansi >"${FOLLOW_LOG}" 2>&1 &
  local logs_pid=$!

  local line
  trap 'FOLLOW_STATUS=interrupted' INT
  while IFS= read -r line; do
    printf '%s\n' "${line}"
    case "${line}" in
      *"MIGRATION SUCCESSFUL"* | *"DRY RUN SUCCESSFUL"*)
        FOLLOW_STATUS="success"
        break
        ;;
      *"MIGRATION FAILED"* | *"DRY RUN FAILED"* | *"panicked at"* | *"error: could not compile"*)
        FOLLOW_STATUS="failed"
        break
        ;;
    esac
  done < <(tail -n +1 -f "${FOLLOW_LOG}" 2>/dev/null) || true
  local tail_pid=$!
  trap - INT

  kill "${logs_pid}" "${tail_pid}" 2>/dev/null || true
  wait "${logs_pid}" 2>/dev/null || true
}

# Print the interesting lines of the last run
print_summary() {
  local log="$1"
  title "Summary"
  grep -E "bucket\(s\) to migrate|Total files to sync|Would synchronize|Synchronized [0-9]+ objects|Sync took|ERROR|WARN .*(Failed|Bucket)" "${log}" |
    sed -E 's/^.*(INFO|WARN|ERROR) cellar_migration[^:]*: /\1 /' | tail -n 40 || true
}

# Restart the task with the current configuration (incremental: only changed objects are copied)
run_task() {
  local execute="$1"
  local since
  clever env set --alias "${ALIAS}" MIGRATION_EXECUTE "${execute}" >/dev/null
  since="$(now_iso)"
  info "Starting the task (${BOLD}$([[ "${execute}" == "true" ]] && echo "migration" || echo "dry-run")${RESET})..."
  clever restart --alias "${ALIAS}" --exit-on deploy-start --quiet
  follow_task_logs "${since}"
  report_run "${execute}"
}

report_run() {
  local execute="$1"
  print_summary "${FOLLOW_LOG}"
  echo
  case "${FOLLOW_STATUS}" in
    success)
      if [[ "${execute}" == "true" ]]; then
        ok "Migration finished successfully."
      else
        ok "Dry-run finished: the lines above show what will be copied."
      fi
      ;;
    failed)
      warn "The run reported errors (see above). Objects that failed will be retried by the next run."
      hint "Full logs of this run: ${FOLLOW_LOG}"
      ;;
    *)
      warn "Stopped following the logs. The task is still running on Clever Cloud."
      hint "Follow it with: $0 logs --alias ${ALIAS}"
      ;;
  esac
}

# ---------------------------------------------------------------------------
# Setup wizard
# ---------------------------------------------------------------------------

select_org() {
  local purpose="$1"
  local orgs names ids index
  orgs="$(clever curl -s "${API}/organisations" 2>/dev/null || echo '[]')"
  mapfile -t ids < <(jq -r 'sort_by(.name) | .[].id' <<<"${orgs}")
  mapfile -t names < <(jq -r 'sort_by(.name) | .[] | "\(.name)  \(.id)"' <<<"${orgs}")

  if ((${#ids[@]} == 0)); then
    ask "ID of the organisation ${purpose}"
    return
  fi
  if ((${#ids[@]} == 1)); then
    printf '%s' "${ids[0]}"
    return
  fi
  info "Organisation ${purpose}:" >/dev/tty
  index="$(choose "Organisation" "${names[@]}")"
  printf '%s' "${ids[${index}]}"
}

# Fill CELLAR_ID, CELLAR_NAME, CELLAR_REGION with a Cellar add-on chosen by the user
# select_cellar_addon <org> <prompt> [exclude_id] [allow_create]
select_cellar_addon() {
  local org="$1" prompt="$2" exclude="${3:-}" allow_create="${4:-false}"
  local addons labels=() ids=() index
  addons="$(clever addon list --org "${org}" --format json |
    jq --arg exclude "${exclude}" '[.[] | select(.providerId == "cellar-addon" and .addonId != $exclude)] | sort_by(.name)')"

  mapfile -t ids < <(jq -r '.[].addonId' <<<"${addons}")
  mapfile -t labels < <(jq -r '.[] | "\(.name)  (region: \(.region), \(.addonId))"' <<<"${addons}")

  if [[ "${allow_create}" == "true" ]]; then
    labels+=("Create a new Cellar add-on")
  fi
  if ((${#labels[@]} == 0)); then
    fail "No Cellar add-on found in this organisation."
  fi

  info "${prompt}" >/dev/tty
  index="$(choose "Add-on" "${labels[@]}")"

  if ((index == ${#ids[@]})); then
    create_cellar_addon "${org}"
  else
    CELLAR_ID="${ids[${index}]}"
    CELLAR_NAME="$(jq -r --arg id "${CELLAR_ID}" '.[] | select(.addonId == $id) | .name' <<<"${addons}")"
    CELLAR_REGION="$(jq -r --arg id "${CELLAR_ID}" '.[] | select(.addonId == $id) | .region' <<<"${addons}")"
  fi
}

create_cellar_addon() {
  local org="$1" regions name region
  regions="$(clever addon providers show cellar-addon 2>/dev/null | sed -n 's/^Available regions: //p')"
  hint "Available Cellar regions: ${regions:-unknown}"
  region="$(ask "Region of the new Cellar add-on" "par")"
  name="$(ask "Name of the new Cellar add-on" "cellar-${region}")"

  info "Creating Cellar add-on ${BOLD}${name}${RESET} in ${region}..."
  clever addon create cellar-addon "${name}" --org "${org}" --region "${region}" --plan S --yes >/dev/null
  CELLAR_ID="$(clever addon list --org "${org}" --format json |
    jq -r --arg name "${name}" '[.[] | select(.providerId == "cellar-addon" and .name == $name)] | last | .addonId')"
  [[ -n "${CELLAR_ID}" && "${CELLAR_ID}" != "null" ]] || fail "Could not find the add-on ${name} after its creation."
  CELLAR_NAME="${name}"
  CELLAR_REGION="${region}"
  ok "Add-on ${name} created (${CELLAR_ID})"
}

# Fill CELLAR_ENDPOINT, CELLAR_KEY, CELLAR_SECRET from the add-on environment
load_cellar_credentials() {
  local addon_id="$1" env
  env="$(clever addon env "${addon_id}" --format json)" ||
    fail "Could not read the credentials of add-on ${addon_id}."
  CELLAR_ENDPOINT="https://$(jq -r '.CELLAR_ADDON_HOST' <<<"${env}")"
  CELLAR_KEY="$(jq -r '.CELLAR_ADDON_KEY_ID' <<<"${env}")"
  CELLAR_SECRET="$(jq -r '.CELLAR_ADDON_KEY_SECRET' <<<"${env}")"
  [[ "${CELLAR_KEY}" != "null" && "${CELLAR_SECRET}" != "null" ]] ||
    fail "Add-on ${addon_id} does not expose Cellar credentials."
}

configure_source() {
  title "1/6 · Source"
  local kind
  kind="$(choose "Where are the buckets to migrate?" \
    "A Cellar add-on on Clever Cloud (e.g. a zone being decommissioned)" \
    "Another S3 service (AWS S3, other S3 compatible provider)")"

  if [[ "${kind}" == "0" ]]; then
    SRC_ORG="$(select_org "of the source add-on")"
    select_cellar_addon "${SRC_ORG}" "Source Cellar add-on:"
    SRC_ADDON_ID="${CELLAR_ID}"
    SRC_LABEL="${CELLAR_NAME} (${CELLAR_REGION})"
    SRC_REGION_ZONE="${CELLAR_REGION}"
    load_cellar_credentials "${SRC_ADDON_ID}"
    MIGRATION_SOURCE_PROVIDER="cellar"
    MIGRATION_SOURCE_ENDPOINT="${CELLAR_ENDPOINT}"
    MIGRATION_SOURCE_REGION=""
    MIGRATION_SOURCE_ACCESS_KEY="${CELLAR_KEY}"
    MIGRATION_SOURCE_SECRET_KEY="${CELLAR_SECRET}"
    ok "Source: ${SRC_LABEL} — ${MIGRATION_SOURCE_ENDPOINT}"
  else
    SRC_ADDON_ID=""
    SRC_REGION_ZONE=""
    if [[ "$(choose "Provider" "AWS S3" "Other S3 compatible service (custom endpoint)")" == "0" ]]; then
      MIGRATION_SOURCE_PROVIDER="aws-s3"
      MIGRATION_SOURCE_REGION="$(ask "AWS region of the buckets" "eu-west-1")"
      MIGRATION_SOURCE_ENDPOINT=""
      SRC_LABEL="AWS S3 (${MIGRATION_SOURCE_REGION})"
    else
      MIGRATION_SOURCE_PROVIDER="cellar"
      MIGRATION_SOURCE_ENDPOINT="$(ask "Endpoint URL (https://...)")"
      MIGRATION_SOURCE_REGION=""
      SRC_LABEL="${MIGRATION_SOURCE_ENDPOINT}"
    fi
    MIGRATION_SOURCE_ACCESS_KEY="$(ask "Access key")"
    MIGRATION_SOURCE_SECRET_KEY="$(ask_secret "Secret key (hidden)")"
    ok "Source: ${SRC_LABEL}"
  fi
}

configure_destination() {
  title "2/6 · Destination"
  DST_ORG="$(select_org "of the destination add-on")"
  select_cellar_addon "${DST_ORG}" "Destination Cellar add-on (it will receive the buckets):" "${SRC_ADDON_ID}" true
  DST_ADDON_ID="${CELLAR_ID}"
  DST_LABEL="${CELLAR_NAME} (${CELLAR_REGION})"
  DST_REGION_ZONE="${CELLAR_REGION}"
  load_cellar_credentials "${DST_ADDON_ID}"
  MIGRATION_DESTINATION_ENDPOINT="${CELLAR_ENDPOINT}"
  MIGRATION_DESTINATION_ACCESS_KEY="${CELLAR_KEY}"
  MIGRATION_DESTINATION_SECRET_KEY="${CELLAR_SECRET}"

  if [[ "${MIGRATION_DESTINATION_ENDPOINT}" == "${MIGRATION_SOURCE_ENDPOINT}" ]]; then
    warn "Source and destination are on the same Cellar cluster (${MIGRATION_DESTINATION_ENDPOINT})."
    hint "Bucket names are unique per cluster: you will have to give the destination buckets a different name (prefix)."
  fi
  ok "Destination: ${DST_LABEL} — ${MIGRATION_DESTINATION_ENDPOINT}"
}

# List the source buckets with the aws CLI, when available
list_source_buckets() {
  command -v aws >/dev/null 2>&1 || return 1
  local args=(s3api list-buckets --query 'Buckets[].Name' --output text)
  if [[ -n "${MIGRATION_SOURCE_ENDPOINT}" ]]; then
    args=(--endpoint-url "${MIGRATION_SOURCE_ENDPOINT}" "${args[@]}")
  fi
  AWS_ACCESS_KEY_ID="${MIGRATION_SOURCE_ACCESS_KEY}" \
    AWS_SECRET_ACCESS_KEY="${MIGRATION_SOURCE_SECRET_KEY}" \
    AWS_DEFAULT_REGION="${MIGRATION_SOURCE_REGION:-us-east-1}" \
    AWS_CONFIG_FILE=/dev/null AWS_SHARED_CREDENTIALS_FILE=/dev/null \
    timeout 30 aws "${args[@]}" 2>/dev/null | tr '\t' '\n' | sed '/^$/d'
}

configure_buckets() {
  title "3/6 · Buckets"
  local buckets
  if buckets="$(list_source_buckets)" && [[ -n "${buckets}" ]]; then
    info "Buckets found on the source ($(wc -l <<<"${buckets}")):"
    sed 's/^/  • /' <<<"${buckets}"
    echo
  else
    hint "(Install the aws CLI to see the list of the source buckets here.)"
  fi

  MIGRATION_SOURCE_BUCKET=""
  MIGRATION_DESTINATION_BUCKET=""
  MIGRATION_DESTINATION_BUCKET_PREFIX=""

  if [[ "$(choose "What do you want to migrate?" "All the buckets of the source (recommended to empty an add-on)" "A single bucket")" == "1" ]]; then
    MIGRATION_SOURCE_BUCKET="$(ask "Source bucket")"
    MIGRATION_DESTINATION_BUCKET="$(ask "Destination bucket name" "${MIGRATION_SOURCE_BUCKET}")"
  fi

  hint "Destination buckets keep the source names. They are created when missing; existing ones are completed (nothing is deleted)."
  if [[ "${MIGRATION_DESTINATION_ENDPOINT}" == "${MIGRATION_SOURCE_ENDPOINT}" ]] ||
    confirm "Add a prefix to the destination bucket names (e.g. 'new' gives new-<bucket>)?" n; then
    MIGRATION_DESTINATION_BUCKET_PREFIX="$(ask "Prefix (a '-' is added after it)")"
  fi
}

suggest_app_region() {
  local zone
  for zone in "${DST_REGION_ZONE}" "${SRC_REGION_ZONE}"; do
    [[ "${zone}" == *hds* ]] && { printf '%s' "${zone}"; return; }
  done
  printf '%s' "${DST_REGION_ZONE:-par}"
}

configure_app() {
  title "4/6 · Migration task"
  local existing=()
  mapfile -t existing < <(linked_aliases)
  if ((${#existing[@]} > 0)); then
    warn "This repository is already linked to: ${existing[*]}"
    if confirm "Reuse one of them (its configuration will be replaced)?" y; then
      if ((${#existing[@]} == 1)); then ALIAS="${existing[0]}"; else ALIAS="${existing[$(choose "Application" "${existing[@]}")]}"; fi
      APP_EXISTS=true
      MIGRATION_THREADS="$(ask "Number of objects transferred in parallel" "${DEFAULT_THREADS}")"
      return
    fi
  fi
  APP_EXISTS=false

  if [[ "${SRC_REGION_ZONE}" == *hds* || "${DST_REGION_ZONE}" == *hds* ]]; then
    warn "The data is hosted in an HDS zone: the migration task processes this data, run it in an HDS region too."
  fi
  hint "Run the task close to the data: in the region of the destination (or source) add-on."
  APP_REGION="$(ask "Region of the migration task (par, parhds, rbxhds, ...)" "$(suggest_app_region)")"
  APP_ORG="$(ask "Organisation of the migration task" "${DST_ORG}")"
  ALIAS="$(ask "Name of the migration application" "cellar-migration-$(date +%Y%m%d)")"

  info ""
  info "Instance size: the migration is network bound, more vCPUs allow more parallel transfers."
  local flavors=("M  (4 vCPUs, 4 GiB)  — small add-ons (< 100 GB)" "L  (6 vCPUs, 8 GiB)  — recommended" "XL (8 vCPUs, 16 GiB)" "2XL (12 vCPUs, 24 GiB)" "3XL (16 vCPUs, 32 GiB) — huge add-ons (several TB, millions of objects)")
  local flavor_names=(M L XL 2XL 3XL)
  APP_FLAVOR="${flavor_names[$(choose "Instance size" "${flavors[@]}")]}"
  local suggested=$(($(flavor_cpus "${APP_FLAVOR}") * THREADS_PER_CPU))
  MIGRATION_THREADS="$(ask "Number of objects transferred in parallel" "${suggested}")"
}

apply_configuration() {
  title "5/6 · Creating the migration task"

  if [[ "${APP_EXISTS}" == "false" ]]; then
    info "Creating the application ${BOLD}${ALIAS}${RESET} (Rust task, region ${APP_REGION})..."
    clever create --type rust --task "${RUN_COMMAND}" --region "${APP_REGION}" --org "${APP_ORG}" --alias "${ALIAS}" "${ALIAS}" >/dev/null
    ok "Application created and linked to this repository (.clever.json)"
    info "Setting the instance size (${APP_FLAVOR}, build on ${BUILD_FLAVOR})..."
    clever scale --alias "${ALIAS}" --flavor "${APP_FLAVOR}" --build-flavor "${BUILD_FLAVOR}" >/dev/null
  fi

  info "Setting the environment variables..."
  # Values are read from this script's environment: secrets never appear on a command line
  export CC_RUN_COMMAND="${RUN_COMMAND}"
  export CC_RUST_BIN="cellar-migration"
  export CC_CACHE_DEPENDENCIES="true"
  export RUST_LOG="info"
  export MIGRATION_EXECUTE="false"
  export MIGRATION_SOURCE_PROVIDER MIGRATION_SOURCE_ACCESS_KEY MIGRATION_SOURCE_SECRET_KEY
  export MIGRATION_DESTINATION_ENDPOINT MIGRATION_DESTINATION_ACCESS_KEY MIGRATION_DESTINATION_SECRET_KEY

  local vars=(CC_RUN_COMMAND CC_RUST_BIN CC_CACHE_DEPENDENCIES RUST_LOG MIGRATION_EXECUTE
    MIGRATION_SOURCE_PROVIDER MIGRATION_SOURCE_ACCESS_KEY MIGRATION_SOURCE_SECRET_KEY
    MIGRATION_DESTINATION_ENDPOINT MIGRATION_DESTINATION_ACCESS_KEY MIGRATION_DESTINATION_SECRET_KEY)
  local optional_vars=(MIGRATION_THREADS MIGRATION_SOURCE_ENDPOINT MIGRATION_SOURCE_REGION MIGRATION_SOURCE_BUCKET
    MIGRATION_DESTINATION_BUCKET MIGRATION_DESTINATION_BUCKET_PREFIX)
  local var
  for var in "${optional_vars[@]}"; do
    if [[ -n "${!var:-}" ]]; then
      export "${var?}"
      vars+=("${var}")
    else
      # Remove a value left by a previous configuration
      clever env rm --alias "${ALIAS}" "${var}" >/dev/null 2>&1 || true
    fi
  done

  clever env import-vars --alias "${ALIAS}" "$(IFS=,; echo "${vars[*]}")" >/dev/null
  ok "Configuration saved on ${ALIAS}"
}

print_recap() {
  title "Recap"
  info "  Source       : ${SRC_LABEL}"
  info "  Destination  : ${DST_LABEL}"
  if [[ -n "${MIGRATION_SOURCE_BUCKET}" ]]; then
    info "  Buckets      : ${MIGRATION_SOURCE_BUCKET} → ${MIGRATION_DESTINATION_BUCKET_PREFIX:+${MIGRATION_DESTINATION_BUCKET_PREFIX}-}${MIGRATION_DESTINATION_BUCKET}"
  else
    info "  Buckets      : all${MIGRATION_DESTINATION_BUCKET_PREFIX:+ (destination names prefixed with ${MIGRATION_DESTINATION_BUCKET_PREFIX}-)}"
  fi
  if [[ "${APP_EXISTS}" == "true" ]]; then
    info "  Task         : ${ALIAS} (existing application)"
  else
    info "  Task         : ${ALIAS} — ${APP_FLAVOR} in ${APP_REGION}"
  fi
  info "  Parallelism  : ${MIGRATION_THREADS:-default} objects"
  echo
}

deploy_and_migrate() {
  title "6/6 · Dry-run then migration"

  if [[ -n "$(git status --porcelain --untracked-files=no)" ]]; then
    warn "You have uncommitted changes: only the committed code (HEAD) is deployed."
  fi

  info "Deploying the migration tool. The first build compiles the tool on Clever Cloud and takes several minutes."
  info "The task then starts in ${BOLD}dry-run${RESET} mode: it only lists the objects to copy, nothing is written."
  confirm "Deploy now?" y || {
    info "You can deploy later with: clever deploy --alias ${ALIAS}"
    exit 0
  }

  local since
  since="$(now_iso)"
  # A reused application may already run this commit
  clever deploy --alias "${ALIAS}" --same-commit-policy rebuild --exit-on deploy-start ||
    fail "Deployment failed. Check the build logs with: clever logs --alias ${ALIAS}"
  follow_task_logs "${since}"
  report_run false

  [[ "${FOLLOW_STATUS}" == "interrupted" ]] && exit 0
  if [[ "${FOLLOW_STATUS}" == "failed" ]]; then
    warn "Fix the errors above before migrating (credentials, bucket names already taken, ...), then run: $0 dry-run"
    exit 1
  fi

  echo
  warn "The next step copies the objects to ${DST_LABEL}. Existing objects with the same name are overwritten."
  if confirm "Start the migration now?" n; then
    run_task true
    [[ "${FOLLOW_STATUS}" == "success" ]] && print_next_steps
  else
    info "Start it later with: ${BOLD}$0 sync${RESET}"
  fi
}

print_next_steps() {
  local sync_command="${1:-$0 sync}" mode="${2:-task}"
  local cleanup_line="6. Once everything works, delete the migration task: ${BOLD}$0 cleanup${RESET}"
  [[ "${mode}" == "local" ]] && cleanup_line="6. Once everything works, and after a safety period, delete the source add-on."
  title "Next steps"
  cat <<EOF
The data is copied, but your applications still use the source add-on. To switch without losing data:

  1. Run the migration again just before switching, to copy the latest changes (it only copies new or modified objects):
       ${BOLD}${sync_command}${RESET}
  2. Stop the writes on the source (maintenance mode or stop the applications writing to it).
  3. Run a last synchronization: ${BOLD}${sync_command}${RESET}
  4. Point your applications to the destination add-on:
     - unlink the source add-on and link the destination one, or update their CELLAR_ADDON_* variables
       (the host changes: ${MIGRATION_DESTINATION_ENDPOINT#https://}).
     - restart them and check they work.
  5. Check the parts that are ${BOLD}not${RESET} migrated by this tool and recreate them if you use them:
     - bucket policies (s3cmd info s3://<bucket> / s3cmd setpolicy),
     - CORS configuration (s3cmd getcors / s3cmd setcors),
     - lifecycle rules, versioning, static website configuration,
     - ACLs of the buckets themselves (object ACLs "public-read" are migrated).
  ${cleanup_line}
EOF
  if [[ "${mode}" != "local" ]]; then
    echo "     and, after a safety period, the source add-on."
    echo
    echo "The task stops by itself after each run: it is only billed while it runs."
  fi
}

cmd_setup() {
  check_requirements
  title "Cellar migration on Clever Cloud"
  info "This assistant copies your buckets to a Cellar add-on using a Clever Cloud task."
  info "Nothing is deleted: the source is only read, the destination only receives objects."

  configure_source
  configure_destination
  configure_buckets
  configure_app
  print_recap
  confirm "Apply this configuration?" y || exit 0
  apply_configuration
  deploy_and_migrate
}

# ---------------------------------------------------------------------------
# Local mode: same assistant, but the migration runs on this machine
# ---------------------------------------------------------------------------

cpu_count() { getconf _NPROCESSORS_ONLN 2>/dev/null || nproc 2>/dev/null || echo 4; }

# Fill LOCAL_BINARY with a migration binary: built from this repository, or found in the PATH
prepare_local_binary() {
  title "5/6 · Migration tool"
  if command -v cargo >/dev/null 2>&1; then
    info "Building the migration tool (the first build takes a few minutes)..."
    (cd "${REPO_DIR}" && cargo build --release --locked --bin cellar-migration) ||
      fail "The build failed (see above)."
    LOCAL_BINARY="${REPO_DIR}/target/release/cellar-migration"
  elif command -v cellar-migration >/dev/null 2>&1; then
    LOCAL_BINARY="$(command -v cellar-migration)"
    warn "cargo not found: using ${LOCAL_BINARY} ($("${LOCAL_BINARY}" --version 2>/dev/null || echo "unknown version"))."
  else
    fail "Install Rust (https://rustup.rs) to build the tool, or put a cellar-migration binary (see the GitHub releases) in your PATH."
  fi
  ok "Using ${LOCAL_BINARY}"
}

configure_local() {
  title "4/6 · Local run"
  if [[ "${SRC_REGION_ZONE}" == *hds* || "${DST_REGION_ZONE}" == *hds* ]]; then
    warn "The data is hosted in an HDS zone: running locally makes health data transit through this machine."
    hint "Prefer the Clever Cloud task ('$0 setup'), which runs in an HDS region."
    confirm "Continue locally anyway?" n || exit 0
  fi
  hint "Everything is downloaded and uploaded through this machine: the speed depends on your connection."
  local suggested=$(($(cpu_count) * THREADS_PER_CPU))
  ((suggested > 32)) && suggested=32
  MIGRATION_THREADS="$(ask "Number of objects transferred in parallel" "${suggested}")"
}

print_local_recap() {
  title "Recap"
  info "  Source       : ${SRC_LABEL}"
  info "  Destination  : ${DST_LABEL}"
  if [[ -n "${MIGRATION_SOURCE_BUCKET}" ]]; then
    info "  Buckets      : ${MIGRATION_SOURCE_BUCKET} → ${MIGRATION_DESTINATION_BUCKET_PREFIX:+${MIGRATION_DESTINATION_BUCKET_PREFIX}-}${MIGRATION_DESTINATION_BUCKET}"
  else
    info "  Buckets      : all${MIGRATION_DESTINATION_BUCKET_PREFIX:+ (destination names prefixed with ${MIGRATION_DESTINATION_BUCKET_PREFIX}-)}"
  fi
  info "  Runs on      : this machine"
  info "  Parallelism  : ${MIGRATION_THREADS} objects"
  echo
}

# The migration tool reads its configuration from MIGRATION_* variables:
# secrets are passed through the environment, never on the command line.
export_local_configuration() {
  local var
  for var in MIGRATION_SOURCE_PROVIDER MIGRATION_SOURCE_ACCESS_KEY MIGRATION_SOURCE_SECRET_KEY \
    MIGRATION_DESTINATION_ENDPOINT MIGRATION_DESTINATION_ACCESS_KEY MIGRATION_DESTINATION_SECRET_KEY \
    MIGRATION_THREADS MIGRATION_SOURCE_ENDPOINT MIGRATION_SOURCE_REGION MIGRATION_SOURCE_BUCKET \
    MIGRATION_DESTINATION_BUCKET MIGRATION_DESTINATION_BUCKET_PREFIX; do
    if [[ -n "${!var:-}" ]]; then
      export "${var?}"
    else
      unset "${var}"
    fi
  done
  export RUST_LOG="${RUST_LOG:-info}"
}

# Run the migration locally. Sets FOLLOW_STATUS and FOLLOW_LOG like follow_task_logs.
run_local() {
  local execute="$1" status
  local args=(migrate)
  [[ "${execute}" == "true" ]] && args+=(--execute)
  FOLLOW_LOG="$(mktemp -t cellar-migration-logs.XXXXXX)"

  info "Starting the $([[ "${execute}" == "true" ]] && echo "migration" || echo "dry-run") (Ctrl+C stops it, running it again only copies what is missing)..."
  trap 'echo; warn "Interrupted. Run the migration again to copy the remaining objects."; exit 130' INT
  set +e
  "${LOCAL_BINARY}" "${args[@]}" 2>&1 | tee "${FOLLOW_LOG}"
  status=${PIPESTATUS[0]}
  set -e
  trap - INT

  if ((status == 0)); then FOLLOW_STATUS="success"; else FOLLOW_STATUS="failed"; fi
  report_run "${execute}"
}

cmd_local() {
  check_requirements
  # MIGRATION_* variables left in this shell would be read by the migration tool
  local var
  for var in $(compgen -e MIGRATION_ || true); do unset "${var}"; done

  title "Cellar migration from this machine"
  info "This assistant copies your buckets to a Cellar add-on, running the migration on this machine."
  info "Nothing is deleted: the source is only read, the destination only receives objects."

  configure_source
  configure_destination
  configure_buckets
  configure_local
  print_local_recap
  confirm "Continue?" y || exit 0
  prepare_local_binary
  export_local_configuration

  title "6/6 · Dry-run then migration"
  info "The ${BOLD}dry-run${RESET} only lists the objects to copy, nothing is written."
  run_local false
  if [[ "${FOLLOW_STATUS}" == "failed" ]]; then
    warn "Fix the errors above before migrating (credentials, bucket names already taken, ...), then run: $0 local"
    exit 1
  fi

  echo
  warn "The next step copies the objects to ${DST_LABEL}. Existing objects with the same name are overwritten."
  confirm "Start the migration now?" n || exit 0
  run_local true
  [[ "${FOLLOW_STATUS}" == "success" ]] || exit 1
  print_next_steps "answer yes to the 'synchronization again' question below (or run $0 local)" local

  # Incremental synchronizations, e.g. right before and after stopping the writes on the source
  while echo && confirm "Run an incremental synchronization again now (only new or modified objects)?" n; do
    run_local true
  done
}

# ---------------------------------------------------------------------------
# Maintenance commands
# ---------------------------------------------------------------------------

cmd_dry_run() {
  check_requirements
  select_alias
  run_task false
}

cmd_sync() {
  check_requirements
  select_alias
  warn "This copies the new and modified objects to the destination."
  confirm "Start the migration on ${ALIAS}?" y || exit 0
  run_task true
}

cmd_logs() {
  check_requirements
  select_alias
  clever logs --alias "${ALIAS}" --since 1h
}

cmd_status() {
  check_requirements
  select_alias
  clever status --alias "${ALIAS}"
  echo
  info "Configuration (secrets hidden):"
  clever env --alias "${ALIAS}" --format json |
    jq -r 'if type == "array" then .[] | [.name, .value] else to_entries[] | [.key, .value] end
      | select(.[0] | test("^(MIGRATION_|CC_RUN)"))
      | "  \(.[0])=\(if (.[0] | test("SECRET")) then "********" else .[1] end)"'
  echo
  hint "Last runs: clever activity --alias ${ALIAS}"
}

cmd_cleanup() {
  check_requirements
  select_alias
  warn "This deletes the application ${ALIAS} (the add-ons and their data are kept)."
  confirm "Delete ${ALIAS}?" n || exit 0
  clever delete --alias "${ALIAS}" --yes
  ok "Application ${ALIAS} deleted."
}

main() {
  local command="setup"
  while (($# > 0)); do
    case "$1" in
      -a | --alias)
        ALIAS="${2:?--alias needs a value}"
        shift 2
        ;;
      -h | --help | help)
        usage
        exit 0
        ;;
      setup | dry-run | sync | logs | status | cleanup | local)
        command="$1"
        shift
        ;;
      *)
        usage
        fail "Unknown argument: $1"
        ;;
    esac
  done

  case "${command}" in
    setup) cmd_setup ;;
    dry-run) cmd_dry_run ;;
    sync) cmd_sync ;;
    logs) cmd_logs ;;
    status) cmd_status ;;
    cleanup) cmd_cleanup ;;
    local) cmd_local ;;
  esac
}

main "$@"
