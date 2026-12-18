#!/usr/bin/env bash
set -euo pipefail

CONNECT_URL="${CONNECT_URL:-http://localhost:8083}"
SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"

for command in curl jq; do
  if ! command -v "$command" >/dev/null 2>&1; then
    printf 'ERRO: comando obrigatório não encontrado: %s\n' "$command" >&2
    exit 1
  fi
done

wait_for_connect() {
  local attempt
  for attempt in $(seq 1 60); do
    if curl -fsS "$CONNECT_URL/connectors" >/dev/null 2>&1; then
      return 0
    fi
    sleep 5
  done

  printf 'ERRO: Kafka Connect não ficou pronto em %s após 5 minutos.\n' "$CONNECT_URL" >&2
  curl -fsS "$CONNECT_URL/connectors" >/dev/null
}

wait_for_connector() {
  local name="$1"
  local response_with_status
  local http_status
  local status
  local attempt

  for attempt in $(seq 1 60); do
    if ! response_with_status="$(curl -sS -w $'\n%{http_code}' "$CONNECT_URL/connectors/$name/status")"; then
      printf 'ERRO: não foi possível consultar o status do conector %s.\n' "$name" >&2
      return 1
    fi
    http_status="${response_with_status##*$'\n'}"
    status="${response_with_status%$'\n'*}"

    if [[ "$http_status" == "404" ]]; then
      sleep 5
      continue
    fi

    if [[ ! "$http_status" =~ ^2[0-9]{2}$ ]]; then
      printf 'ERRO: consulta ao status de %s retornou HTTP %s:\n' "$name" "$http_status" >&2
      if ! jq . <<<"$status" >&2; then
        printf '%s\n' "$status" >&2
      fi
      return 1
    fi

    if jq -e '(.connector.state == "RUNNING") and ((.tasks | length) > 0) and all(.tasks[]; .state == "RUNNING")' \
      >/dev/null <<<"$status"; then
      printf 'Conector %s: RUNNING\n' "$name"
      return 0
    fi

    if jq -e '(.connector.state == "FAILED") or any(.tasks[]?; .state == "FAILED")' \
      >/dev/null <<<"$status"; then
      printf 'ERRO: conector %s falhou:\n' "$name" >&2
      jq . <<<"$status" >&2
      return 1
    fi

    sleep 5
  done

  printf 'ERRO: conector %s não ficou RUNNING após 5 minutos:\n' "$name" >&2
  jq . <<<"$status" >&2
  return 1
}

wait_for_connect

for file in "$SCRIPT_DIR"/mongo-sink-*.json; do
  name="$(basename "$file" .json)"
  printf 'Aplicando %s...\n' "$name"
  response_with_status="$(curl -sS -w $'\n%{http_code}' -X PUT -H "Content-Type: application/json" \
    --data @"$file" "$CONNECT_URL/connectors/$name/config")"
  http_status="${response_with_status##*$'\n'}"
  response="${response_with_status%$'\n'*}"

  if [[ ! "$http_status" =~ ^2[0-9]{2}$ ]]; then
    printf 'ERRO: Kafka Connect rejeitou %s (HTTP %s):\n' "$name" "$http_status" >&2
    if ! jq . <<<"$response" >&2; then
      printf '%s\n' "$response" >&2
    fi
    exit 1
  fi

  if ! jq -e --arg name "$name" '.name == $name' >/dev/null <<<"$response"; then
    printf 'ERRO: resposta inesperada do Kafka Connect ao aplicar %s:\n' "$name" >&2
    jq . <<<"$response" >&2
    exit 1
  fi
  wait_for_connector "$name"
done