#!/bin/sh
set -eu

script_dir=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
LBFT_DB_PASSWORD=$(security find-generic-password -a cynapsa-lbft -s cynapsa-lbft-db -w)
export LBFT_DB_PASSWORD

case "${1:-}" in
  up)
    docker compose -f "$script_dir/compose.yaml" up -d db files maps-1 maps-2 maps-3 orchestrator
    ;;
  batch)
    docker compose -f "$script_dir/compose.yaml" run --rm client agent_client.py --batch
    ;;
  client)
    shift
    docker compose -f "$script_dir/compose.yaml" run --rm client agent_client.py "$@"
    ;;
  status)
    docker compose -f "$script_dir/compose.yaml" ps
    ;;
  logs)
    shift
    docker compose -f "$script_dir/compose.yaml" logs --tail=100 "$@"
    ;;
  stop)
    docker compose -f "$script_dir/compose.yaml" stop
    ;;
  *)
    echo 'usage: ./run-local.sh {up|batch|client [args...]|status|logs [service...]|stop}' >&2
    exit 64
    ;;
esac
