#!/usr/bin/env python3
"""
calibrate.py — калибровка батча для одного n.

Батчи соответствуют реальному поведению балансировщика:
  n<=14 : cluster_batch=2, boinc_batch=2
  n>=15 : cluster_batch=1, boinc_batch=1

Записывает batch-время в system_perf.cluster_cold_sec / boinc_cold_sec.

Использование:
    python3 scripts/calibrate.py --n 14
"""
import argparse
import logging
import os
import subprocess
import time
from pathlib import Path

import psycopg2
from dotenv import load_dotenv

load_dotenv()

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s", datefmt="%H:%M:%S")
log = logging.getLogger(__name__)

ROOT = Path(__file__).parent.parent

# Батчи — соответствуют реальному поведению балансировщика
def batch_sizes(n: int) -> tuple[int, int]:
    """Возвращает (cluster_batch, boinc_batch)."""
    if n <= 14:
        return 2, 2
    return 1, 1  # n >= 15


def get_conn():
    return psycopg2.connect(os.environ["DATABASE_URL"])


def find_and_assign(conn, n: int, mode: str) -> tuple[list[int], list[int]]:
    cluster_batch, boinc_batch = batch_sizes(n)
    need = cluster_batch + boinc_batch
    with conn.cursor() as cur:
        cur.execute("""
            SELECT id FROM tasks
            WHERE status = 'pending' AND assigned_to IS NULL AND n = %s
            ORDER BY id LIMIT %s
            FOR UPDATE SKIP LOCKED
        """, (n, need))
        rows = cur.fetchall()
    if len(rows) < need:
        raise RuntimeError(f"Нужно минимум {need} pending задач для n={n}, найдено {len(rows)}")
    cluster_ids = [r[0] for r in rows[:cluster_batch]]
    boinc_ids   = [r[0] for r in rows[cluster_batch:]]
    all_ids = cluster_ids + boinc_ids
    with conn.cursor() as cur:
        cur.execute("""
            UPDATE tasks SET
                status         = 'pending',
                submitted_time = NULL,
                finished_time  = NULL,
                result         = NULL,
                error_msg      = NULL
            WHERE id = ANY(%s)
        """, (all_ids,))
        for cid in cluster_ids:
            cur.execute("UPDATE tasks SET assigned_to='cluster', run_mode=%s, assigned_time=NOW() WHERE id=%s", (mode, cid))
        for bid in boinc_ids:
            cur.execute("UPDATE tasks SET assigned_to='boinc', run_mode=%s, assigned_time=NOW() WHERE id=%s", (mode, bid))
    conn.commit()
    return cluster_ids, boinc_ids


def get_status(conn, task_id: int) -> str:
    with conn.cursor() as cur:
        cur.execute("SELECT status FROM tasks WHERE id=%s", (task_id,))
        return cur.fetchone()[0]


def get_elapsed(conn, task_ids: list[int]) -> float:
    """Время батча: MAX(finished_time) - MIN(submitted_time)."""
    with conn.cursor() as cur:
        cur.execute("""
            SELECT MIN(submitted_time), MAX(finished_time)
            FROM tasks WHERE id = ANY(%s)
        """, (task_ids,))
        row = cur.fetchone()
    if row and row[0] and row[1]:
        return (row[1] - row[0]).total_seconds()
    return 0.0


def checkin_clients():
    log.info("check-in клиентов...")
    subprocess.run(["./scripts/checkin_clients.sh", "--rounds", "1"],
                   cwd=str(ROOT), capture_output=True)
    log.info("check-in выполнен")


def write_cold_sec(conn, n: int, cluster_sec: float, boinc_sec: float | None, mode: str):
    with conn.cursor() as cur:
        if boinc_sec is not None:
            cur.execute("""
                INSERT INTO system_perf (n, run_mode, cluster_cold_sec, boinc_cold_sec,
                                         cluster_samples, boinc_samples)
                VALUES (%s, %s, %s, %s, 0, 0)
                ON CONFLICT (n, run_mode) DO UPDATE SET
                    cluster_cold_sec = EXCLUDED.cluster_cold_sec,
                    boinc_cold_sec   = EXCLUDED.boinc_cold_sec,
                    updated_at       = NOW()
            """, (n, mode, cluster_sec, boinc_sec))
        else:
            cur.execute("""
                INSERT INTO system_perf (n, run_mode, cluster_cold_sec, cluster_samples, boinc_samples)
                VALUES (%s, %s, %s, 0, 0)
                ON CONFLICT (n, run_mode) DO UPDATE SET
                    cluster_cold_sec = EXCLUDED.cluster_cold_sec,
                    updated_at       = NOW()
            """, (n, mode, cluster_sec))
    conn.commit()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--n",    type=int, required=True)
    parser.add_argument("--mode", default="smart", choices=["smart", "simple"])
    args = parser.parse_args()

    cb, bb = batch_sizes(args.n)
    log.info("=== Калибровка n=%d mode=%s  cluster_batch=%d  boinc_batch=%d ===",
             args.n, args.mode, cb, bb)

    conn = get_conn()
    cluster_ids, boinc_ids = find_and_assign(conn, args.n, args.mode)
    log.info("cluster tasks=%s  boinc tasks=%s", cluster_ids, boinc_ids or "—")

    if boinc_ids:
        while any(get_status(conn, bid) == "pending" for bid in boinc_ids):
            time.sleep(1)
        checkin_clients()

    while True:
        cs_list = [get_status(conn, cid) for cid in cluster_ids]
        bs_list = [get_status(conn, bid) for bid in boinc_ids]
        if boinc_ids:
            log.info("cluster=%s  boinc=%s", cs_list, bs_list)
        else:
            log.info("cluster=%s", cs_list)
        if (all(cs in ("done", "failed") for cs in cs_list) and
                all(bs in ("done", "failed") for bs in bs_list)):
            break
        time.sleep(2)

    cluster_sec = get_elapsed(conn, cluster_ids)
    boinc_sec   = get_elapsed(conn, boinc_ids) if boinc_ids else None

    if boinc_sec is not None:
        log.info("cluster=%.3fs  boinc=%.3fs", cluster_sec, boinc_sec)
    else:
        log.info("cluster=%.3fs", cluster_sec)

    write_cold_sec(conn, args.n, cluster_sec, boinc_sec, args.mode)
    log.info("записано в system_perf  n=%d  run_mode=%s", args.n, args.mode)

    conn.close()


if __name__ == "__main__":
    main()
