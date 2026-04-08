#!/usr/bin/env python3
"""
Мост между Neon DB и BOINC: забирает задачи assigned_to='boinc'
и создаёт шардированные workunits.
Шардинг (smart): n<=14 → K=2, n>=15 → K=4.
"""
import argparse
import json
import logging
import subprocess
import time
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import psycopg2
import psycopg2.extras
import pymysql
import pymysql.cursors

_MSK = ZoneInfo("Europe/Moscow")

BOINC_DB = dict(
    host="localhost", user="boincadm", password="foobar99", db="test",
    cursorclass=pymysql.cursors.DictCursor
)
SHARD_REFRESH_INTERVAL = 10
CLIENT_ACTIVE_WINDOW = 86400

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [bridge] %(message)s",
    datefmt="%H:%M:%S",
)
logging.Formatter.converter = lambda *_: datetime.now(_MSK).timetuple()
log = logging.getLogger(__name__)


def get_neon(url):
    conn = psycopg2.connect(url)
    conn.autocommit = False
    return conn

def get_boinc():
    return pymysql.connect(**BOINC_DB)


def get_client_stats(boinc):
    with boinc.cursor() as cur:
        cur.execute(
            "SELECT COUNT(*) AS cnt, COALESCE(SUM(p_ncpus), 0) AS total_cpus "
            "FROM host WHERE rpc_time > UNIX_TIMESTAMP() - %s",
            (CLIENT_ACTIVE_WINDOW,)
        )
        row = cur.fetchone()
    return max(int(row["cnt"] or 0), 1), max(int(row["total_cpus"] or 0), 1)


def count_wu_states(boinc):
    with boinc.cursor() as cur:
        cur.execute("""
            SELECT
                COUNT(DISTINCT CASE WHEN r.server_state = 2 THEN r.workunitid END) AS unsent,
                COUNT(DISTINCT CASE WHEN r.server_state = 4 THEN r.workunitid END) AS computing
            FROM result r
            JOIN workunit wu ON wu.id = r.workunitid
            JOIN app ON app.id = wu.appid AND app.name = 'transversal'
        """)
        row = cur.fetchone()
    return int(row["unsent"] or 0), int(row["computing"] or 0)


def shards_for_n(n, mode):
    if mode != "smart":
        return 1
    return 2 if n <= 14 else 4


def stage_input(project_dir, filename, content):
    result = subprocess.run(
        [str(project_dir / "bin" / "dir_hier_path"), filename],
        capture_output=True, text=True, cwd=str(project_dir)
    )
    dest = Path(result.stdout.strip())
    if not dest.is_absolute():
        dest = project_dir / "download" / result.stdout.strip()
    dest.parent.mkdir(parents=True, exist_ok=True)
    dest.write_bytes(content)


def create_wu(project_dir, wu_name, input_fname):
    cmd = [
        str(project_dir / "bin" / "create_work"),
        "--appname",         "transversal",
        "--wu_name",         wu_name,
        "--wu_template",     "templates/transversal_in",
        "--result_template", "templates/transversal_out",
        "--command_line",    "input.json output.json",
        input_fname,
    ]
    r = subprocess.run(cmd, capture_output=True, text=True, cwd=str(project_dir))
    if r.returncode != 0:
        log.error("create_work failed for %s: %s", wu_name, r.stderr.strip())
        return 0
    conn = get_boinc()
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT id FROM workunit WHERE name=%s", (wu_name,))
            row = cur.fetchone()
        return int(row["id"]) if row else 0
    finally:
        conn.close()


def submit_pending(neon, boinc, project_dir, args):
    cur = neon.cursor(cursor_factory=psycopg2.extras.RealDictCursor)
    cur.execute(
        """SELECT id, task_type, n, square
           FROM tasks
           WHERE status = 'pending'
             AND assigned_to = 'boinc'
           ORDER BY id
           FOR UPDATE SKIP LOCKED"""
    )
    tasks = cur.fetchall()
    if not tasks:
        cur.close()
        return 0

    ts = int(time.time())
    submitted = 0

    for task in tasks:
        task_id = task["id"]
        n = task["n"]
        square = task["square"] if isinstance(task["square"], list) else json.loads(task["square"])
        K = shards_for_n(n, args.mode)

        log.info("task %d n=%d K=%d", task_id, n, K)

        all_ok = True
        for i in range(K):
            wu_name = f"transversal_{task_id}_s{i}of{K}_{ts}"
            input_fname = f"{wu_name}.json"
            payload = json.dumps({
                "task_id": str(task_id),
                "n": n,
                "square": square,
                "shard_index": i,
                "shard_total": K,
            }, indent=2).encode()

            try:
                stage_input(project_dir, input_fname, payload)
                wu_id = create_wu(project_dir, wu_name, input_fname)
                if not wu_id:
                    all_ok = False
                    break
            except Exception as e:
                log.error("task %d shard %d/%d: %s", task_id, i, K, e)
                all_ok = False
                break

        if all_ok:
            cur.execute(
                "UPDATE tasks SET status='submitted', submitted_time=CLOCK_TIMESTAMP() WHERE id=%s",
                (task_id,)
            )
            log.info("task %d n=%d K=%d → submitted", task_id, n, K)
            submitted += 1
        else:
            log.warning("task %d: failed to submit all shards, skipping", task_id)

    neon.commit()
    cur.close()
    return submitted


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--project-dir",   default="/home/boincadm/projects/test")
    parser.add_argument("--db-url",        required=True)
    parser.add_argument("--poll-interval", type=int, default=5)
    parser.add_argument("--mode",          default="smart", choices=["smart", "simple"])
    args = parser.parse_args()

    project_dir = Path(args.project_dir)
    log.info("started  project=%s  poll=%ds  mode=%s",
             project_dir, args.poll_interval, args.mode)

    neon = get_neon(args.db_url)
    cycle = 0

    try:
        while True:
            try:
                boinc = get_boinc()

                if cycle % SHARD_REFRESH_INTERVAL == 0:
                    num_clients, total_cpus = get_client_stats(boinc)
                    log.info("clients=%d  total_cpus=%d", num_clients, total_cpus)

                unsent, computing = count_wu_states(boinc)
                log.info("WU: unsent=%d  computing=%d", unsent, computing)

                submit_pending(neon, boinc, project_dir, args)
                boinc.close()

            except Exception as e:
                log.error("loop error: %s", e, exc_info=True)
                try:
                    neon.rollback()
                except Exception:
                    pass
                try:
                    neon.close()
                except Exception:
                    pass
                neon = get_neon(args.db_url)

            cycle += 1
            time.sleep(args.poll_interval)
    finally:
        neon.close()


if __name__ == "__main__":
    main()
