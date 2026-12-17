#!/usr/bin/env bash
set -euo pipefail

: "${M2_IMAGE_REF:?}" "${M2_ARCH:?}" "${M2_REVISION:?}" "${M2_SOURCE:?}"
ci_dir="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
actual="$(docker image inspect "$M2_IMAGE_REF" \
  --format '{{.Os}}/{{.Architecture}} {{index .Config.Labels "org.opencontainers.image.revision"}} {{index .Config.Labels "org.opencontainers.image.source"}}')"
expected="linux/$M2_ARCH $M2_REVISION $M2_SOURCE"
if [[ "$actual" != "$expected" ]]; then
  printf 'Unexpected image metadata.\nExpected: %s\nActual:   %s\n' "$expected" "$actual" >&2
  exit 1
fi

project_dir="$(mktemp -d "${TMPDIR:-/tmp}/m2-image-ci-XXXXXXXX")"
project="${project_dir##*/}"
compose=(docker compose --env-file /dev/null --project-name "${project,,}" --file "$ci_dir/smoke-image.compose.yml")
cleanup() {
  status=$?
  if (( status != 0 )); then
    "${compose[@]}" ps --all || true
    "${compose[@]}" logs --no-color || true
  fi
  "${compose[@]}" down --volumes || status=1
  rmdir "$project_dir" || status=1
  exit "$status"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

"${compose[@]}" up --detach --wait --wait-timeout 180
"${compose[@]}" exec -T module2-api python - < "$ci_dir/smoke-event-store.py"
