#!/usr/bin/env bash
# run_benchmark.sh — запуск всех демонов бенчмарка одной командой
#
# Использование:
#   ./scripts/run_benchmark.sh [--mode simple|smart] [--poll 10]
#
# Запускает параллельно:
#   - slurm_submitter + slurm_collector на кластере (SSH)
#   - bridge на BOINC сервере (SSH)
#   - balancer локально
#   - checkin_clients через 30с после старта
#
# Логи пишутся в /tmp/bench.log и выводятся вместе.
# Ctrl+C останавливает все процессы.

set -e
cd "$(dirname "$0")/.."

# ── Аргументы ─────────────────────────────────────────────────
MODE="simple"
RR_MODE=""
POLL=1
CHECKIN_DELAY=10
BOINC_ONLY=0

while [[ $# -gt 0 ]]; do
    case $1 in
        --mode)       MODE="$2";    shift 2 ;;
        --rr-mode)    RR_MODE="$2"; shift 2 ;;
        --poll)       POLL="$2";    shift 2 ;;
        --boinc-only) BOINC_ONLY=1; shift ;;
        *) echo "Неизвестный аргумент: $1"; exit 1 ;;
    esac
done

# ── Переменные из config.yaml ──────────────────────────────────
BOINC_HOST=$(python3    -c "import yaml; c=yaml.safe_load(open('config.yaml')); print(c['server']['host'])")
SLURM_HOST=$(python3    -c "import yaml; c=yaml.safe_load(open('config.yaml')); print(c['cluster']['head']['host'])")
SSH_USER=$(python3      -c "import yaml; c=yaml.safe_load(open('config.yaml')); print(c['ssh']['user'])")
SSH_KEY=$(python3       -c "import yaml; c=yaml.safe_load(open('config.yaml')); print(c['ssh']['key_path'])")
SLURM_KEY=$(python3     -c "import yaml; c=yaml.safe_load(open('config.yaml')); print(c['cluster']['ssh_key'])")
PROJECT_DIR=$(python3   -c "import yaml; c=yaml.safe_load(open('config.yaml')); print(c['server']['project_dir'])")
SLURM_KEY_EXP="${SLURM_KEY/#\~/$HOME}"

# ── DATABASE_URL из .env ───────────────────────────────────────
if [[ -f .env ]]; then
    export $(grep -v '^#' .env | grep DATABASE_URL | xargs)
fi

if [[ -z "$DATABASE_URL" ]]; then
    echo "[ERROR] DATABASE_URL не задан. Проверь .env"
    exit 1
fi

# ── Cleanup ────────────────────────────────────────────────────
# Выносим до запуска, чтобы использовать и при старте и при выходе.
_kill_remote() {
    ssh -i "$SLURM_KEY_EXP" -o StrictHostKeyChecking=no -o ConnectTimeout=5 \
        "${SSH_USER}@${SLURM_HOST}" \
        "pkill -f slurm_submitter.py; pkill -f slurm_collector.py" 2>/dev/null || true
    # bridge запускается через sudo -u boincadm → нужен sudo pkill
    ssh -i "$SSH_KEY" -o StrictHostKeyChecking=no -o ConnectTimeout=5 \
        "${SSH_USER}@${BOINC_HOST}" "sudo pkill -f bridge.py" 2>/dev/null || true
}

cleanup() {
    echo ""
    echo "[stop] останавливаю все процессы..."
    # Убиваем детей subshell (ssh, awk), потом сами subshell
    pkill -P "${PID_SUBMITTER:-0}" 2>/dev/null || true
    pkill -P "${PID_COLLECTOR:-0}" 2>/dev/null || true
    pkill -P "${PID_BRIDGE:-0}"   2>/dev/null || true
    pkill -P "${PID_BALANCER:-0}" 2>/dev/null || true
    pkill -P "${PID_CHECKIN:-0}"  2>/dev/null || true
    kill "${PID_SUBMITTER:-}" "${PID_COLLECTOR:-}" "${PID_BRIDGE:-}" \
         "${PID_BALANCER:-}" "${PID_CHECKIN:-}" "${PID_TAIL:-}" 2>/dev/null || true
    _kill_remote
    rm -f /tmp/bench_pids
    echo "[stop] готово"
    exit 0
}
trap cleanup INT TERM

# ── Убить предыдущие экземпляры ───────────────────────────────
echo "[init] завершаю предыдущие процессы..."

# Убить локальные хвосты и awk от прошлых запусков
pkill -f "balancer.py"          2>/dev/null || true
pkill -f "tail.*bench.log"      2>/dev/null || true
pkill -f "awk.*\[submitter\]"   2>/dev/null || true
pkill -f "awk.*\[collector\]"   2>/dev/null || true
pkill -f "awk.*\[bridge\]"      2>/dev/null || true

# Убить процессы прошлого запуска по PID-файлу
if [[ -f /tmp/bench_pids ]]; then
    while IFS= read -r pid; do
        pkill -P "$pid" 2>/dev/null || true
        kill   "$pid"   2>/dev/null || true
    done < /tmp/bench_pids
    rm -f /tmp/bench_pids
fi

# Убить удалённые процессы (bridge.py живёт как boincadm → нужен sudo)
_kill_remote

# Отменить старые BOINC WU (unsent + in_progress results → error)
echo "[init] отменяю старые BOINC WU..."
ssh -i "$SSH_KEY" -o StrictHostKeyChecking=no -o ConnectTimeout=5 \
    "${SSH_USER}@${BOINC_HOST}" \
    "mysql -u boincadm -pfoobar99 test -e \"
        UPDATE result SET server_state=5, outcome=3, client_state=0
        WHERE server_state IN (1,2) AND appid=(SELECT id FROM app WHERE name='transversal');
        UPDATE workunit SET error_mask=error_mask|16
        WHERE id IN (SELECT workunitid FROM result WHERE outcome=3)
          AND canonical_resultid=0;
    \"" 2>/dev/null || true
echo "[init] старые BOINC WU отменены"
sleep 2

# ── Лог-файлы ─────────────────────────────────────────────────
LOG=/tmp/bench.log
> "$LOG"

echo "╔══════════════════════════════════════════════════════╗"
echo "║  Бенчмарк  mode=$MODE  poll=${POLL}s"
echo "╚══════════════════════════════════════════════════════╝"
echo "  BOINC сервер : $BOINC_HOST"
echo "  Slurm head   : $SLURM_HOST"
echo "  Лог          : $LOG"
echo ""

# ── Запуск демонов в фоне ─────────────────────────────────────

# 1a. Slurm submitter на кластере
(
    ssh -i "$SLURM_KEY_EXP" -o StrictHostKeyChecking=no \
        "${SSH_USER}@${SLURM_HOST}" \
        "python3 /shared/bin/slurm_submitter.py \
            --db-url '$DATABASE_URL' \
            --mode $MODE \
            --filter transversal \
            --poll-interval $POLL" 2>&1 \
    | awk '{print "[submitter] " $0; fflush()}' >> "$LOG"
) &
PID_SUBMITTER=$!
echo "[start] slurm_submitter  PID=$PID_SUBMITTER"

# 1b. Slurm collector на кластере
(
    ssh -i "$SLURM_KEY_EXP" -o StrictHostKeyChecking=no \
        "${SSH_USER}@${SLURM_HOST}" \
        "python3 /shared/bin/slurm_collector.py \
            --db-url '$DATABASE_URL' \
            --filter transversal \
            --poll-interval 0.5" 2>&1 \
    | awk '{print "[collector] " $0; fflush()}' >> "$LOG"
) &
PID_COLLECTOR=$!
echo "[start] slurm_collector  PID=$PID_COLLECTOR"

# 2. Bridge на BOINC сервере (запускается как boincadm через sudo)
(
    ssh -i "$SSH_KEY" -o StrictHostKeyChecking=no \
        "${SSH_USER}@${BOINC_HOST}" \
        "sudo -u boincadm python3 $PROJECT_DIR/app_transversal/bridge.py \
            --project-dir $PROJECT_DIR \
            --db-url '$DATABASE_URL' \
            --mode $MODE \
            --poll-interval $POLL" 2>&1 \
    | awk '{print "[bridge]   " $0; fflush()}' >> "$LOG"
) &
PID_BRIDGE=$!
echo "[start] bridge         PID=$PID_BRIDGE"

# 3. Балансировщик локально
(
    python3 balancer.py \
        --db-url        "$DATABASE_URL" \
        --mode          "$MODE" \
        ${RR_MODE:+--rr-mode "$RR_MODE"} \
        --poll-interval "$POLL" 2>&1 \
    | awk '{print "[balancer] " $0; fflush()}' >> "$LOG"
) &
PID_BALANCER=$!
echo "[start] balancer       PID=$PID_BALANCER"

# 4. Check-in клиентов через CHECKIN_DELAY секунд
(
    sleep "$CHECKIN_DELAY"
    echo "[checkin]  запуск check-in клиентов..." >> "$LOG"
    ./scripts/checkin_clients.sh --rounds 1 2>&1 \
        | awk '{print "[checkin]  " $0; fflush()}' >> "$LOG"
    echo "[checkin]  завершён" >> "$LOG"
) &
PID_CHECKIN=$!
echo "[start] checkin        PID=$PID_CHECKIN (через ${CHECKIN_DELAY}s)"

# Сохраняем PIDs для корректной очистки при следующем запуске
printf '%s\n' "$PID_SUBMITTER" "$PID_COLLECTOR" "$PID_BRIDGE" "$PID_BALANCER" "$PID_CHECKIN" > /tmp/bench_pids

echo ""
echo "── Лог (Ctrl+C для остановки всех) ───────────────────"

# ── Единый поток логов ────────────────────────────────────────
if [[ $BOINC_ONLY -eq 1 ]]; then
    tail -f "$LOG" | grep --line-buffered -E "\[(balancer|bridge|checkin)\]" &
else
    tail -f "$LOG" &
fi
PID_TAIL=$!

wait "$PID_SUBMITTER" "$PID_COLLECTOR" "$PID_BRIDGE" "$PID_BALANCER" 2>/dev/null
kill "$PID_TAIL" 2>/dev/null || true
cleanup
