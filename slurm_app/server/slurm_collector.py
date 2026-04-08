#!/usr/bin/env python3
"""
Собирает результаты Slurm jobs из /shared/results и записывает
в Neon DB (tasks, system_perf, node_intervals).
"""

import argparse
import json
import time
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import psycopg2
from psycopg2.extras import RealDictCursor

_MSK = ZoneInfo("Europe/Moscow")

SHARED_TASKS   = Path("/shared/tasks")
SHARED_RESULTS = Path("/shared/results")


def log(msg):
    ts = datetime.now(_MSK).strftime("%H:%M:%S")
    print(f"[collector] {ts}  {msg}", flush=True)


def get_conn(db_url):
    return psycopg2.connect(db_url)


def query(conn, sql, params=None):
    with conn.cursor(cursor_factory=RealDictCursor) as cur:
        cur.execute(sql, params)
        try:
            return cur.fetchall()
        except Exception:
            return []


def execute(db_url, sql, params=None):
    conn = psycopg2.connect(db_url)
    try:
        with conn.cursor() as cur:
            cur.execute(sql, params)
        conn.commit()
    finally:
        conn.close()


def read_json_retry(path, retries=5, delay=0.5):
    last_exc = None
    for _ in range(retries):
        try:
            text = path.read_text()
            if text.strip():
                return json.loads(text)
        except Exception as e:
            last_exc = e
        time.sleep(delay)
    raise ValueError(f"Не удалось прочитать {path} после {retries} попыток: {last_exc}")


def run(db_url, task_filter, poll_interval):
    filter_clause = "" if task_filter == "all" else "AND task_type = %s"
    filter_params = () if task_filter == "all" else (task_filter,)

    log(f"Старт. filter={task_filter}  poll={poll_interval}s")

    conn = get_conn(db_url)

    while True:
        try:
            in_flight = query(conn,
                f"""SELECT id, task_type, n, run_mode
                    FROM tasks
                    WHERE status = 'submitted'
                      AND assigned_to = 'cluster'
                      {filter_clause}""",
                filter_params or None
            )
            conn.rollback()

            for task in in_flight:
                tid       = task["id"]
                task_type = task["task_type"]

                # K из файла входных данных
                meta = SHARED_TASKS / f"{tid}_s0.json"
                if meta.exists():
                    K = json.loads(meta.read_text()).get("shard_total", 1)
                else:
                    K = 1

                if K == 1:
                    result_path = SHARED_RESULTS / f"{tid}.json"
                    if not result_path.exists():
                        continue

                    try:
                        result = read_json_retry(result_path)
                    except Exception as e:
                        log(f"  [error] читаю результат {tid}: {e}")
                        execute(db_url, """
                            UPDATE tasks SET status='failed', error_msg=%s, finished_time=CLOCK_TIMESTAMP()
                            WHERE id=%s
                        """, (str(e), tid))
                        continue

                    node_name   = result.pop("_node", "unknown")
                    elapsed     = result.get("resources", {}).get("wall_time_sec", 0.0)
                    comp_start  = result.get("comp_start_time")
                    comp_finish = result.get("comp_finish_time")
                    num_cpu     = result.get("resources", {}).get("num_cpu")
                    intervals   = [(node_name, 0, 1, comp_start, comp_finish, num_cpu)]

                else:
                    shard_paths = [SHARED_RESULTS / f"{tid}_s{i}.json" for i in range(K)]
                    if not all(p.exists() for p in shard_paths):
                        continue

                    total_found = 0
                    total_bt    = 0
                    max_elapsed = 0.0
                    shard_nodes = []
                    shard_comp_starts   = []
                    shard_comp_finishes = []
                    shard_num_cpus      = []
                    base_res = {}

                    try:
                        for i, path in enumerate(shard_paths):
                            r = read_json_retry(path)
                            shard_nodes.append(r.pop("_node", "unknown"))
                            shard_time = r.get("resources", {}).get("wall_time_sec", 0.0)
                            shard_comp_starts.append(r.get("comp_start_time"))
                            shard_comp_finishes.append(r.get("comp_finish_time"))
                            shard_num_cpus.append(r.get("resources", {}).get("num_cpu"))
                            if i == 0:
                                base_res = r.get("resources", {})
                            total_found += r.get("transversals_found", 0)
                            total_bt    += r.get("backtracks", 0)
                            max_elapsed  = max(max_elapsed, shard_time)
                    except Exception as e:
                        log(f"  [error] читаю шард результата {tid}: {e}")
                        execute(db_url, """
                            UPDATE tasks SET status='failed', error_msg=%s, finished_time=CLOCK_TIMESTAMP()
                            WHERE id=%s
                        """, (str(e), tid))
                        continue

                    elapsed   = max_elapsed
                    node_name = ",".join(shard_nodes)
                    result = {
                        "task_id":            str(tid),
                        "n":                  task["n"],
                        "shard_total":        K,
                        "shard_nodes":        shard_nodes,
                        "transversals_found": total_found,
                        "backtracks":         total_bt,
                        "resources":          {**base_res, "wall_time_sec": max_elapsed},
                    }
                    intervals = [
                        (shard_nodes[i], i, K, shard_comp_starts[i], shard_comp_finishes[i], shard_num_cpus[i])
                        for i in range(K)
                    ]
                    log(f"  #{tid:>4}  {task_type:<12}  n={task['n']}  "
                        f"nodes={node_name}  shards={K}  transversals={total_found}  wall={elapsed:.3f}s  done")

                execute(db_url, """
                    UPDATE tasks
                    SET status='done', result=%s, finished_time=CLOCK_TIMESTAMP()
                    WHERE id=%s
                """, (json.dumps(result), tid))

                task_run_mode = task.get("run_mode") or "unknown"

                execute(db_url, """
                    INSERT INTO system_perf (n, run_mode, cluster_avg_sec, cluster_samples)
                    SELECT %s, %s,
                           AVG(EXTRACT(EPOCH FROM (finished_time - submitted_time))),
                           COUNT(*)
                    FROM tasks
                    WHERE status = 'done'
                      AND assigned_to = 'cluster'
                      AND n = %s
                      AND run_mode = %s
                      AND finished_time IS NOT NULL
                      AND submitted_time IS NOT NULL
                    ON CONFLICT (n, run_mode) DO UPDATE SET
                        cluster_avg_sec = EXCLUDED.cluster_avg_sec,
                        cluster_samples = EXCLUDED.cluster_samples,
                        updated_at      = CLOCK_TIMESTAMP()
                """, (task["n"], task_run_mode, task["n"], task_run_mode))

                for stat_node, shard_i, shard_tot, comp_start, comp_finish, num_cpu in intervals:
                    execute(db_url, """
                        INSERT INTO node_intervals
                            (task_id, node_id, system, shard_index, shard_total,
                             comp_start_time, comp_finish_time, is_canonical, num_cpu)
                        VALUES (%s, %s, 'cluster', %s, %s, %s, %s, NULL, %s)
                    """, (tid, stat_node, shard_i, shard_tot, comp_start, comp_finish, num_cpu))

                if K == 1:
                    log(f"  #{tid:>4}  {task_type:<12}  n={task['n']}  "
                        f"node={node_name}  wall={elapsed:.3f}s  done")

            if not in_flight:
                log("нет submitted задач")

        except Exception as e:
            log(f"iteration error: {e}")
            try:
                conn.rollback()
            except Exception:
                pass
            try:
                conn.close()
            except Exception:
                pass
            conn = get_conn(db_url)

        time.sleep(poll_interval)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--db-url",        required=True)
    parser.add_argument("--filter",        default="all", choices=["all", "transversal", "mates"])
    parser.add_argument("--poll-interval", type=float, default=0.5)
    args = parser.parse_args()

    run(args.db_url, args.filter, args.poll_interval)
