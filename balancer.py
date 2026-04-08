#!/usr/bin/env python3
"""
Балансировщик задач между Slurm кластером и BOINC.

Smart mode: два независимых таймера (cluster_remaining, boinc_remaining),
декрементируются каждый тик. Когда таймер <= lookahead — назначаем батч,
таймер += avg_sec из system_perf.

Simple mode: round-robin (strict — без ограничений, least-conn — пропускает
систему если inflight >= лимита).
"""

import argparse
import logging
import subprocess
import threading
import time
from datetime import datetime
from zoneinfo import ZoneInfo

import psycopg2
import psycopg2.extras

_MSK = ZoneInfo("Europe/Moscow")

# simple mode
BOINC_MIN_COMPUTING = 3
CLUSTER_WORKERS     = 2

# smart mode
CLUSTER_LOOKAHEAD = 2.5
BOINC_LOOKAHEAD   = 13.0
MAX_INFLIGHT      = 8

CLUSTER_CYCLE = [
    (1,  12, 2, "tiny"),
    (13, 13, 2, "small"),
    (14, 14, 2, "medium"),
    (15, 99, 1, "large"),
]

BOINC_CYCLE = [
    (14, 14, 2, "medium"),
    (15, 99, 1, "large"),
]

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [balancer] %(message)s",
    datefmt="%H:%M:%S",
)
logging.Formatter.converter = lambda *_: datetime.now(_MSK).timetuple()
log = logging.getLogger(__name__)


def get_conn(db_url):
    conn = psycopg2.connect(db_url)
    conn.autocommit = False
    return conn


def fetch_pending_n_range(conn, n_min, n_max, limit):
    with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
        cur.execute("""
            SELECT id, n FROM tasks
            WHERE status = 'pending' AND assigned_to IS NULL
              AND n BETWEEN %s AND %s
            ORDER BY id
            LIMIT %s
            FOR UPDATE SKIP LOCKED
        """, (n_min, n_max, limit))
        return cur.fetchall()


def assign_tasks(conn, assignments):
    with conn.cursor() as cur:
        for task_id, assigned_to, run_mode in assignments:
            cur.execute("""
                UPDATE tasks
                SET assigned_to = %s, run_mode = %s, assigned_time = NOW()
                WHERE id = %s AND assigned_to IS NULL
            """, (assigned_to, run_mode, task_id))
    conn.commit()


def get_system_avg(conn, system, n_min, n_max, run_mode):
    col = "cluster" if system == "cluster" else "boinc"
    with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
        cur.execute(f"""
            SELECT MAX(COALESCE({col}_avg_sec, {col}_cold_sec)) AS avg_sec
            FROM system_perf
            WHERE n BETWEEN %s AND %s AND run_mode = %s
        """, (n_min, n_max, run_mode))
        row = cur.fetchone()
    val = row["avg_sec"] if row else None
    return float(val) if val is not None else None


def count_inflight(conn, system):
    with conn.cursor() as cur:
        cur.execute("""
            SELECT COUNT(*) FROM tasks
            WHERE assigned_to = %s AND status IN ('pending', 'submitted')
        """, (system,))
        return cur.fetchone()[0]


def init_timers(conn, run_mode):
    def estimate(system, lookahead):
        with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
            cur.execute("""
                SELECT n, run_mode,
                       EXTRACT(EPOCH FROM (
                           CLOCK_TIMESTAMP() - COALESCE(submitted_time, assigned_time)
                       )) AS elapsed_sec
                FROM tasks
                WHERE assigned_to = %s AND status IN ('pending', 'submitted')
                ORDER BY COALESCE(submitted_time, assigned_time) DESC
                LIMIT 1
            """, (system,))
            row = cur.fetchone()
        if not row:
            return 0.0
        mode = row["run_mode"] or run_mode
        avg = get_system_avg(conn, system, row["n"], row["n"], mode)
        if avg is None:
            return lookahead + 1
        return max(0.0, avg - (row["elapsed_sec"] or 0.0))

    c_rem = estimate("cluster", CLUSTER_LOOKAHEAD)
    b_rem = estimate("boinc",   BOINC_LOOKAHEAD)
    conn.rollback()
    return c_rem, b_rem


def submission_watcher(db_url):
    """Один раз при первом submitted BOINC задании — checkin клиентов."""
    conn = get_conn(db_url)
    conn.autocommit = True
    checkin_done = False

    while True:
        try:
            if not checkin_done:
                with conn.cursor() as cur:
                    cur.execute("""
                        SELECT MAX(submitted_time) FROM tasks
                        WHERE assigned_to = 'boinc' AND status = 'submitted'
                    """)
                    row = cur.fetchone()
                    latest = row[0] if row else None

                if latest:
                    log.info("boinc first submission → checkin_clients (delay 4s)")
                    time.sleep(4)
                    subprocess.Popen(
                        ["./scripts/checkin_clients.sh", "--rounds", "1"],
                        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                    )
                    checkin_done = True
        except Exception as e:
            log.error("submission_watcher error: %s", e)
            try:
                conn.close()
            except Exception:
                pass
            conn = get_conn(db_url)
            conn.autocommit = True

        time.sleep(1)


def assign_from_cycle(conn, cycle, cycle_idx, system, mode):
    """Пробует назначить один батч из цикла. Возвращает (tasks, new_idx) или (None, idx)."""
    for i in range(len(cycle)):
        idx = (cycle_idx + i) % len(cycle)
        n_min, n_max, count, label = cycle[idx]
        tasks = fetch_pending_n_range(conn, n_min, n_max, count)
        if not tasks:
            conn.rollback()
            continue
        assign_tasks(conn, [(t["id"], system, mode) for t in tasks])
        return tasks, label, (idx + 1) % len(cycle)
    conn.rollback()
    return None, None, cycle_idx


def run(args):
    if args.mode == "simple":
        log.info("start  mode=simple  rr=%s  poll=%ds  boinc=%d  cluster=%d",
                 args.rr_mode, args.poll_interval, BOINC_MIN_COMPUTING, CLUSTER_WORKERS)
    else:
        log.info("start  mode=smart  poll=%ds  cluster_lookahead=%.1fs  max_inflight=%d",
                 args.poll_interval, CLUSTER_LOOKAHEAD, MAX_INFLIGHT)

    if args.mode == "smart":
        t = threading.Thread(target=submission_watcher, args=(args.db_url,), daemon=True)
        t.start()

    conn = get_conn(args.db_url)
    cluster_cycle_idx = 0
    boinc_cycle_idx   = 0

    if args.mode == "smart":
        cluster_remaining, boinc_remaining = init_timers(conn, args.mode)
        log.info("init   c_rem=%.1fs  b_rem=%.1fs", cluster_remaining, boinc_remaining)
    else:
        cluster_remaining = 0.0
        boinc_remaining   = 0.0

    last_tick = time.monotonic()
    rr_turn   = 0

    try:
        while True:
            try:
                if args.mode == "simple":
                    cluster_inflight = count_inflight(conn, "cluster")
                    boinc_inflight   = count_inflight(conn, "boinc")

                    assigned = False
                    for _ in range(2):
                        target = "cluster" if rr_turn == 0 else "boinc"

                        if args.rr_mode == "least-conn":
                            limit = CLUSTER_WORKERS if target == "cluster" else BOINC_MIN_COMPUTING
                            inflight = cluster_inflight if target == "cluster" else boinc_inflight
                            if inflight >= limit:
                                rr_turn = 1 - rr_turn
                                continue

                        tasks = fetch_pending_n_range(conn, 1, 99, 1)
                        if tasks:
                            assign_tasks(conn, [(tasks[0]["id"], target, "simple")])
                            log.info("-> %-7s task %d n=%d", target, tasks[0]["id"], tasks[0]["n"])
                            rr_turn = 1 - rr_turn
                            assigned = True
                        else:
                            conn.rollback()
                        break

                    if not assigned:
                        conn.rollback()

                else:
                    now = time.monotonic()
                    dt = now - last_tick
                    last_tick = now
                    cluster_remaining = max(0.0, cluster_remaining - dt)
                    boinc_remaining   = max(0.0, boinc_remaining - dt)

                    any_assigned = False

                    # кластер
                    if cluster_remaining <= CLUSTER_LOOKAHEAD:
                        if count_inflight(conn, "cluster") >= MAX_INFLIGHT:
                            cluster_remaining = CLUSTER_LOOKAHEAD + 1
                            conn.rollback()
                        else:
                            tasks, label, cluster_cycle_idx = assign_from_cycle(
                                conn, CLUSTER_CYCLE, cluster_cycle_idx, "cluster", args.mode)
                            if tasks:
                                n_min, n_max = min(t["n"] for t in tasks), max(t["n"] for t in tasks)
                                avg = get_system_avg(conn, "cluster", n_min, n_max, args.mode)
                                cluster_remaining += avg if avg is not None else CLUSTER_LOOKAHEAD + 1
                                ids_str = "  ".join(f"task {t['id']} n={t['n']}" for t in tasks)
                                log.info("-> cluster [%s] %d: %s  (c_rem->%.1fs)",
                                         label, len(tasks), ids_str, cluster_remaining)
                                any_assigned = True

                    # BOINC
                    if boinc_remaining <= 0:
                        if count_inflight(conn, "boinc") >= MAX_INFLIGHT:
                            boinc_remaining = BOINC_LOOKAHEAD + 1
                            conn.rollback()
                        else:
                            tasks, label, boinc_cycle_idx = assign_from_cycle(
                                conn, BOINC_CYCLE, boinc_cycle_idx, "boinc", args.mode)
                            if tasks:
                                n_min, n_max = min(t["n"] for t in tasks), max(t["n"] for t in tasks)
                                avg = get_system_avg(conn, "boinc", n_min, n_max, args.mode)
                                boinc_remaining += avg if avg is not None else BOINC_LOOKAHEAD + 1
                                ids_str = "  ".join(f"task {t['id']} n={t['n']}" for t in tasks)
                                log.info("-> boinc   [%s] %d: %s  (b_rem->%.1fs)",
                                         label, len(tasks), ids_str, boinc_remaining)
                                any_assigned = True

                    if not any_assigned:
                        conn.rollback()
                        log.debug("wait  c_rem=%.1fs  b_rem=%.1fs",
                                  cluster_remaining, boinc_remaining)

            except Exception as e:
                log.error("loop error: %s", e, exc_info=True)
                try:
                    conn.rollback()
                except Exception:
                    pass
                try:
                    conn.close()
                except Exception:
                    pass
                conn = get_conn(args.db_url)

            time.sleep(args.poll_interval)

    finally:
        conn.close()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--db-url",        required=True)
    parser.add_argument("--mode",          required=True, choices=["smart", "simple"])
    parser.add_argument("--rr-mode",       default="least-conn", choices=["strict", "least-conn"])
    parser.add_argument("--poll-interval", type=int, default=1)
    args = parser.parse_args()
    run(args)


if __name__ == "__main__":
    main()
