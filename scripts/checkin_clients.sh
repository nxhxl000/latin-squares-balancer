#!/usr/bin/env bash
# checkin_clients.sh — принудительный check-in всех BOINC клиентов
# Повторяет N раз с паузой, чтобы все клиенты гарантированно получили WU
#
# Использование:
#   ./scripts/checkin_clients.sh [--rounds 6] [--interval 20]

set -e
cd "$(dirname "$0")/.."

ROUNDS=6
INTERVAL=20

while [[ $# -gt 0 ]]; do
    case $1 in
        --rounds)   ROUNDS="$2";   shift 2 ;;
        --interval) INTERVAL="$2"; shift 2 ;;
        *) echo "Неизвестный аргумент: $1"; exit 1 ;;
    esac
done

BOINC_HOST=$(python3 -c "import yaml; c=yaml.safe_load(open('config.yaml')); print(c['server']['host'])")

echo "Check-in клиентов: ${ROUNDS} раундов с паузой ${INTERVAL}s"
echo "─────────────────────────────────────────"

for round in $(seq 1 $ROUNDS); do
    echo "Раунд ${round}/${ROUNDS}:"
    python3 - <<EOF
import yaml, sys
from pathlib import Path
sys.path.insert(0, str(Path('scripts').resolve()))
from ssh_utils import get_ssh_client

with open('config.yaml') as f:
    cfg = yaml.safe_load(f)

project_url = 'http://${BOINC_HOST}/test'

import time as _time
for i, client in enumerate(cfg['clients']):
    host     = client['host']
    name     = client['name']
    key      = client['key_path']
    rpc_pass = client.get('rpc_password', '')
    try:
        cc = get_ssh_client(host, cfg['ssh']['user'], key)
        _, out, _ = cc.exec_command(f"boinccmd --passwd {rpc_pass} --project {project_url} update")
        out.channel.recv_exit_status()
        print(f"  {name} ({host}): ok")
        cc.close()
    except Exception as e:
        print(f"  {name} ({host}): ERROR — {e}")
    # После первого клиента (client3, 4 CPU) ждём 2s чтобы он успел запросить раньше остальных
    if i == 0:
        _time.sleep(2)
EOF
    if [[ $round -lt $ROUNDS ]]; then
        echo "  ждём ${INTERVAL}s..."
        sleep $INTERVAL
    fi
done
echo "─────────────────────────────────────────"
echo "Check-in завершён."
