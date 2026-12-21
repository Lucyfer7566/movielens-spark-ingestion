#!/usr/bin/env bash
set -Eeuo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$ROOT"
COMPOSE_PROJECT="bda501-movielens"
usage() { echo 'Usage: ./project.sh [--project NAME] {init|build|up|status|down|download|profile|seed --dataset fixture|movielens|run --dataset DATASET --run-id ID|test --suite unit|integration|e2e|all|smoke}'; }
if [[ "${1:-}" == "--project" ]]; then
  [[ $# -ge 3 ]] || { usage >&2; exit 2; }
  COMPOSE_PROJECT="$2"; shift 2
fi
cmd="${1:-}"; shift || true
[[ "$COMPOSE_PROJECT" =~ ^[a-z0-9][a-z0-9_-]{0,62}$ ]] || { echo 'Invalid Compose project name' >&2; exit 2; }
compose() { LOCAL_UID="$(id -u)" LOCAL_GID="$(id -g)" docker compose --project-name "$COMPOSE_PROJECT" "$@"; }
pinned_compose() {
  local image_id override code
  image_id="$(docker image inspect bda501/movielens-spark:local --format '{{.Id}}')"
  [[ "$image_id" =~ ^sha256:[0-9a-f]{64}$ ]] || { echo 'Missing immutable runtime image ID' >&2; return 2; }
  mkdir -p "$ROOT/.superpowers"
  override="$(mktemp "$ROOT/.superpowers/pinned-compose.XXXXXX.yaml")"
  printf 'services:\n  spark-job:\n    image: "%s"\n' "$image_id" > "$override"
  if LOCAL_UID="$(id -u)" LOCAL_GID="$(id -g)" docker compose -f "$ROOT/compose.yaml" -f "$override" --project-name "$COMPOSE_PROJECT" run --rm --no-deps -e BDA501_IMAGE_ID="$image_id" "$@"; then code=0; else code=$?; fi
  rm -f "$override"
  return "$code"
}
case "$cmd" in
  init)
    if [[ -e .env ]]; then echo '.env already exists; refusing to overwrite' >&2; exit 2; fi
    secret() { od -An -N24 -tx1 /dev/urandom | tr -d ' \n'; }
    MYSQL_ROOT_PASSWORD="$(secret)" MYSQL_SEED_PASSWORD="$(secret)" MYSQL_READ_PASSWORD="$(secret)" \
      MONGO_ROOT_PASSWORD="$(secret)" MONGO_SEED_PASSWORD="$(secret)" MONGO_READ_PASSWORD="$(secret)" \
      python3 - <<'PY'
import os
from pathlib import Path
values = {
    "MYSQL_DATABASE": "bda501", "MYSQL_ROOT_PASSWORD": os.environ["MYSQL_ROOT_PASSWORD"],
    "MYSQL_SEED_USER": "seed_user", "MYSQL_SEED_PASSWORD": os.environ["MYSQL_SEED_PASSWORD"],
    "MYSQL_READ_USER": "spark_reader", "MYSQL_READ_PASSWORD": os.environ["MYSQL_READ_PASSWORD"],
    "MONGO_DATABASE": "bda501", "MONGO_ROOT_USER": "root", "MONGO_ROOT_PASSWORD": os.environ["MONGO_ROOT_PASSWORD"],
    "MONGO_SEED_USER": "seed_user", "MONGO_SEED_PASSWORD": os.environ["MONGO_SEED_PASSWORD"],
    "MONGO_READ_USER": "spark_reader", "MONGO_READ_PASSWORD": os.environ["MONGO_READ_PASSWORD"],
}
p = Path(".env")
with p.open("x", encoding="utf-8") as f:
    for key, value in values.items(): f.write(f"{key}={value}\n")
p.chmod(0o600)
for d in ("data/raw", "data/manifests", "outputs", "docs/evidence"):
    Path(d).mkdir(parents=True, exist_ok=True)
print("Created .env (0600) and project directories; secret values were not displayed.")
PY
    ;;
  build) compose build --build-arg SOURCE_REVISION="$(git rev-parse HEAD)" spark-job ;;
  up) compose up -d --wait mysql mongo ;;
  status) compose ps ;;
  down) compose down ;;
  download)
    compose run --rm --no-deps -v "$ROOT/data:/workspace/data" spark-job \
      python -m movielens_ingest.download_data --project-root /workspace
    ;;
  profile)
    compose run --rm --no-deps -v "$ROOT/data:/workspace/data" spark-job \
      python -m movielens_ingest.profile_data \
      --movies /workspace/data/raw/movies.csv --ratings /workspace/data/raw/ratings.csv
    ;;
  seed)
    dataset=fixture
    while [[ $# -gt 0 ]]; do
      case "$1" in
        --dataset) [[ $# -ge 2 ]] || { usage >&2; exit 2; }; dataset="$2"; shift 2 ;;
        *) echo "Unknown seed option: $1" >&2; usage >&2; exit 2 ;;
      esac
    done
    case "$dataset" in
      fixture)
        compose run --rm -v "$ROOT/tests/fixtures:/workspace/tests/fixtures:ro" seed-job \
          python -m movielens_ingest.seed --dataset fixture --project-root /workspace
        ;;
      movielens)
        compose run --rm -v "$ROOT/data:/workspace/data:ro" seed-job \
          python -m movielens_ingest.seed --dataset movielens --project-root /workspace
        ;;
      *) echo "Invalid dataset: $dataset" >&2; exit 2 ;;
    esac
    ;;
  run)
    dataset= run_id=
    while [[ $# -gt 0 ]]; do
      case "$1" in
        --dataset) [[ $# -ge 2 ]] || { usage >&2; exit 2; }; dataset="$2"; shift 2 ;;
        --run-id) [[ $# -ge 2 ]] || { usage >&2; exit 2; }; run_id="$2"; shift 2 ;;
        *) echo "Unknown run option: $1" >&2; usage >&2; exit 2 ;;
      esac
    done
    [[ -n "$dataset" && -n "$run_id" ]] || { usage >&2; exit 2; }
    pinned_compose spark-job python -m movielens_ingest.pipeline \
      --dataset "$dataset" --run-id "$run_id"
    ;;
  verify)
    pinned_compose -v "$ROOT/data:/workspace/data:ro" -v "$ROOT/tests/fixtures:/workspace/tests/fixtures:ro" spark-job python -m movielens_ingest.verifier "$@"
    ;;
  test)
    suite=unit
    while [[ $# -gt 0 ]]; do
      case "$1" in
        --suite) [[ $# -ge 2 ]] || { usage >&2; exit 2; }; suite="$2"; shift 2 ;;
        *) echo "Unknown test option: $1" >&2; usage >&2; exit 2 ;;
      esac
    done
    case "$suite" in
      unit) test_path=tests/unit ;;
      integration) test_path=tests/integration ;;
      e2e) test_path=tests/e2e ;;
      all)
        "$0" --project "$COMPOSE_PROJECT" test --suite unit
        "$0" --project "$COMPOSE_PROJECT" test --suite integration
        "$0" --project "$COMPOSE_PROJECT" test --suite e2e
        exit 0 ;;

      *) echo "Invalid test suite: $suite" >&2; exit 2 ;;
    esac
    deps=()
    [[ "$suite" == unit ]] && deps+=(--no-deps)
    runner=spark-job
    [[ "$suite" == unit ]] || runner=seed-job
    compose run --rm "${deps[@]}" -e PYTHONPATH=/opt/app/src \
      -v "$ROOT/src:/opt/app/src:ro" -v "$ROOT/tests:/workspace/tests:ro" -v "$ROOT/scripts:/workspace/scripts:ro" \
      "$runner" python -m pytest -q -p no:cacheprovider "$test_path"
    ;;
  smoke)
    compose run --rm --no-deps seed-job python -m movielens_ingest.smoke --phase probe
    compose run --rm seed-job python -m movielens_ingest.smoke --phase verify
    ;;
  *) usage >&2; exit 2 ;;
esac
