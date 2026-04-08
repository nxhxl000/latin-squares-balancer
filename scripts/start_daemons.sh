#!/usr/bin/env bash
# start_daemons.sh — запускает bridge, slurm_submitter и slurm_collector (без балансировщика).
# Используется для ручной калибровки через calibrate.py.
#
# Использование:
#   ./scripts/start_daemons.sh [--mode simple|smart]

set -e
cd "$(dirname "$0")/.."

MODE="smart"
POLL=1

while [[ $# -gt 0 ]]; do
    case $1 in
        --mode) MODE="$2"; shift 2 ;;
        --poll) POLL="$2"; shift 2 ;;
        *) echo "Неизвестный аргумент: $1"; exit 1 ;;
    esac
done

BOINC_HOST=$(python3  -c "import yaml; c=yaml.safe_load(open('config.yaml')); print(c['server']['host'])")
SLURM_HOST=$(python3  -c "import yaml; c=yaml.safe_load(open('config.yaml')); print(c['cluster']['head']['host'])")
SSH_USER=$(python3    -c "import yaml; c=yaml.safe_load(open('config.yaml')); print(c['ssh']['user'])")
SSH_KEY=$(python3     -c "import yaml; c=yaml.safe_load(open('config.yaml')); print(c['ssh']['key_path'])")
SLURM_KEY=$(python3   -c "import yaml; c=yaml.safe_load(open('config.yaml')); print(c['cluster']['ssh_key'])")
PROJECT_DIR=$(python3 -c "import yaml; c=yaml.safe_load(open('config.yaml')); print(c['server']['project_dir'])")
SLURM_KEY_EXP="${SLURM_KEY/#\~/$HOME}"

if [[ -f .env ]]; then
    export $(grep -v '^#' .env | grep DATABASE_URL | xargs)
fi
if [[ -z "$DATABASE_URL" ]]; then
    echo "[ERROR] DATABASE_URL не задан"; exit 1
fi

_kill_remote() {
    ssh -i "$SLURM_KEY_EXP" -o StrictHostKeyChecking=no -o ConnectTimeout=5 \
        "${SSH_USER}@${SLURM_HOST}" \
        "pkill -f slurm_submitter.py; pkill -f slurm_collector.py" 2>/dev/null || true
    ssh -i "$SSH_KEY" -o StrictHostKeyChecking=no -o ConnectTimeout=5 \
        "${SSH_USER}@${BOINC_HOST}" "sudo pkill -f bridge.py" 2>/dev/null || true
}

cleanup() {
    echo ""
    echo "[stop] останавливаю демоны..."
    pkill -P "${PID_SUBMITTER:-0}" 2>/dev/null || true
    pkill -P "${PID_COLLECTOR:-0}" 2>/dev/null || true
    pkill -P "${PID_BRIDGE:-0}" 2>/dev/null || true
    kill "${PID_SUBMITTER:-}" "${PID_COLLECTOR:-}" "${PID_BRIDGE:-}" "${PID_TAIL:-}" 2>/dev/null || true
    _kill_remote
    echo "[stop] готово"
    exit 0
}
trap cleanup INT TERM

echo "[init] завершаю предыдущие процессы..."
_kill_remote
sleep 1

LOG=/tmp/daemons.log
> "$LOG"

echo "bridge + slurm_submitter + slurm_collector  mode=$MODE"
echo "Лог: $LOG"
echo ""

(
    ssh -i "$SLURM_KEY_EXP" -o StrictHostKeyChecking=no \
        "${SSH_USER}@${SLURM_HOST}" \
        "python3 /shared/bin/slurm_submitter.py --db-url '$DATABASE_URL' --mode $MODE --filter transversal --poll-interval $POLL" 2>&1 \
    | awk '{print "[submitter] " $0; fflush()}' >> "$LOG"
) &
PID_SUBMITTER=$!
echo "[start] slurm_submitter  PID=$PID_SUBMITTER"

(
    ssh -i "$SLURM_KEY_EXP" -o StrictHostKeyChecking=no \
        "${SSH_USER}@${SLURM_HOST}" \
        "python3 /shared/bin/slurm_collector.py --db-url '$DATABASE_URL' --filter transversal --poll-interval 0.5" 2>&1 \
    | awk '{print "[collector] " $0; fflush()}' >> "$LOG"
) &
PID_COLLECTOR=$!
echo "[start] slurm_collector  PID=$PID_COLLECTOR"

(
    ssh -i "$SSH_KEY" -o StrictHostKeyChecking=no \
        "${SSH_USER}@${BOINC_HOST}" \
        "sudo -u boincadm python3 $PROJECT_DIR/app_transversal/bridge.py \
            --project-dir $PROJECT_DIR --db-url '$DATABASE_URL' --mode $MODE --poll-interval $POLL" 2>&1 \
    | awk '{print "[bridge]    " $0; fflush()}' >> "$LOG"
) &
PID_BRIDGE=$!
echo "[start] bridge           PID=$PID_BRIDGE"

echo ""
echo "── Лог (Ctrl+C для остановки) ───────────────────"
tail -f "$LOG" &
PID_TAIL=$!

wait "$PID_SUBMITTER" "$PID_COLLECTOR" "$PID_BRIDGE" 2>/dev/null
kill "$PID_TAIL" 2>/dev/null || true
cleanup
