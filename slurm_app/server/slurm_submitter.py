#!/usr/bin/env python3
"""
Читает задачи assigned_to='cluster' из Neon DB и сабмитит Slurm jobs.
n > 14 в smart mode → шардинг по узлам кластера.
"""

import argparse
import json
import subprocess
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import psycopg2
from psycopg2.extras import RealDictCursor

_MSK = ZoneInfo("Europe/Moscow")

SHARED_TASKS   = Path("/shared/tasks")
SHARED_RESULTS = Path("/shared/results")
JOB_SCRIPT     = Path("/shared/bin/job.sh")

N_SHARD_THRESHOLD = 14


def log(msg):
    ts = datetime.now(_MSK).strftime("%H:%M:%S")
    print(f"[submitter] {ts}  {msg}", flush=True)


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


def node_cpus():
    try:
        out = subprocess.check_output(["sinfo", "-h", "-o", "%n %c"], text=True)
        result = {}
        for line in out.splitlines():
            parts = line.split()
            if len(parts) == 2:
                try:
                    result[parts[0]] = int(parts[1])
                except ValueError:
                    pass
        return result
    except Exception as e:
        log(f"sinfo error: {e}")
        return {}


def sbatch(task_id, task_type, ncpus, shard_idx=None, shard_total=None):
    cmd = [
        "sbatch", "--ntasks=1",
        f"--cpus-per-task={ncpus}",
        str(JOB_SCRIPT), str(task_id), task_type,
    ]
    if shard_idx is not None:
        cmd += [str(shard_idx), str(shard_total)]
    try:
        out = subprocess.check_output(cmd, text=True, stderr=subprocess.STDOUT)
        return out.strip().split()[-1]
    except subprocess.CalledProcessError as e:
        log(f"sbatch error task {task_id}: {e.output.strip()}")
        return None


def submit_task(db_url, task, max_cpus, num_nodes, mode):
    tid       = task["id"]
    task_type = task["task_type"]
    n         = task["n"]

    use_sharding = (mode == "smart") and (n > N_SHARD_THRESHOLD)

    if use_sharding:
        K = num_nodes

        def _submit_shard(i):
            inp = {
                "task_id": str(tid), "n": n, "square": task["square"],
                "shard_index": i, "shard_total": K,
            }
            (SHARED_TASKS / f"{tid}_s{i}.json").write_text(json.dumps(inp))
            job_id = sbatch(tid, task_type, max_cpus, shard_idx=i, shard_total=K)
            if job_id is None:
                log(f"  #{tid:>4}  {task_type:<12}  n={n}  shard {i}/{K}  sbatch FAILED")
            else:
                log(f"  #{tid:>4}  {task_type:<12}  n={n}  shard {i}/{K}  → slurm job {job_id}")
            return job_id

        with ThreadPoolExecutor(max_workers=K) as ex:
            results = list(ex.map(_submit_shard, range(K)))
        all_ok = all(jid is not None for jid in results)

        if all_ok:
            execute(db_url, """
                UPDATE tasks SET status='submitted', submitted_time=CLOCK_TIMESTAMP() WHERE id=%s
            """, (tid,))
        else:
            execute(db_url, """
                UPDATE tasks SET status='failed',
                    error_msg='sbatch failed (sharding)', finished_time=CLOCK_TIMESTAMP()
                WHERE id=%s
            """, (tid,))
        return all_ok

    else:
        inp = {
            "task_id": str(tid), "n": n, "square": task["square"],
            "shard_index": 0, "shard_total": 1,
        }
        (SHARED_TASKS / f"{tid}.json").write_text(json.dumps(inp))

        job_id = sbatch(tid, task_type, max_cpus)
        if job_id is None:
            execute(db_url, """
                UPDATE tasks SET status='failed', error_msg='sbatch failed', finished_time=CLOCK_TIMESTAMP()
                WHERE id=%s
            """, (tid,))
            return False

        execute(db_url, """
            UPDATE tasks SET status='submitted', submitted_time=CLOCK_TIMESTAMP() WHERE id=%s
        """, (tid,))
        log(f"  #{tid:>4}  {task_type:<12}  n={n}  cpus={max_cpus}  → slurm job {job_id}")
        return True


def run(db_url, task_filter, mode, poll_interval):
    SHARED_TASKS.mkdir(parents=True, exist_ok=True)
    SHARED_RESULTS.mkdir(parents=True, exist_ok=True)

    try:
        user = subprocess.check_output(["whoami"], text=True).strip()
        subprocess.run(["scancel", f"--user={user}", "--state=PENDING"], check=False)
        subprocess.run(["scancel", f"--user={user}", "--state=RUNNING"], check=False)
        log("Старые Slurm jobs отменены.")
    except Exception as e:
        log(f"scancel: {e}")

    for f in SHARED_TASKS.glob("*.json"):
        f.unlink()
    for f in SHARED_RESULTS.glob("*.json"):
        f.unlink()
    log("Старые task/result файлы очищены.")

    cpus = node_cpus()
    if cpus:
        log(f"Узлы: { {n: c for n, c in cpus.items()} }")
        max_cpus  = max(cpus.values())
        num_nodes = len(cpus)
    else:
        log("sinfo не вернул узлы, cpus-per-task=1, shards=1")
        max_cpus  = 1
        num_nodes = 1

    log(f"Режим: {mode}  max_cpus={max_cpus}  num_nodes={num_nodes}  poll={poll_interval}s")

    filter_clause = "" if task_filter == "all" else "AND task_type = %s"
    filter_params = () if task_filter == "all" else (task_filter,)

    conn = get_conn(db_url)

    while True:
        try:
            pending = query(conn,
                f"""SELECT id, task_type, n, square, run_mode
                    FROM tasks
                    WHERE status = 'pending'
                      AND assigned_to = 'cluster'
                      {filter_clause}
                    ORDER BY assigned_time, id""",
                filter_params or None
            )
            conn.rollback()

            if pending:
                for t in pending:
                    submit_task(db_url, t, max_cpus, num_nodes, mode)
            else:
                log("нет pending задач")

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
    parser.add_argument("--mode",          default="smart", choices=["smart", "simple"])
    parser.add_argument("--poll-interval", type=int, default=1)
    args = parser.parse_args()

    log(f"Старт. filter={args.filter}  mode={args.mode}")
    run(args.db_url, args.filter, args.mode, args.poll_interval)
