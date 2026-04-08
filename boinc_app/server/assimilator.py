#!/usr/bin/env python3
"""
Ассимилятор: собирает результаты валидированных WU, агрегирует шарды
и записывает в Neon DB. Хранит промежуточные шарды в MySQL (shard_results).
WU name format: transversal_{task_id}_s{idx}of{total}_{ts}
"""
import argparse
import json
import logging
import re
import subprocess
import time
import xml.etree.ElementTree as ET
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import psycopg2
import pymysql
import pymysql.cursors

_MSK = ZoneInfo("Europe/Moscow")

BOINC_DB = dict(
    host="localhost", user="boincadm", password="foobar99", db="test",
    cursorclass=pymysql.cursors.DictCursor
)
APP_NAME = "transversal"
WU_RE = re.compile(r"transversal_(\d+)_s(\d+)of(\d+)_")

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [assimilator] %(message)s",
    datefmt="%H:%M:%S",
)
logging.Formatter.converter = lambda *_: datetime.now(_MSK).timetuple()
log = logging.getLogger(__name__)


def get_boinc():
    return pymysql.connect(**BOINC_DB)

def get_neon(db_url):
    return psycopg2.connect(db_url)


def upload_path(project_dir, filename):
    result = subprocess.run(
        [str(project_dir / "bin" / "dir_hier_path"), filename],
        capture_output=True, text=True, cwd=str(project_dir)
    )
    path = result.stdout.strip().replace("/download/", "/upload/", 1)
    return Path(path)


def extract_output_filename(xml_doc_out):
    if isinstance(xml_doc_out, bytes):
        xml_doc_out = xml_doc_out.decode("utf-8", errors="replace")
    try:
        root = ET.fromstring(f"<root>{xml_doc_out}</root>")
        for fi in root.findall("file_info"):
            name = fi.findtext("name")
            if name:
                return name.strip()
    except Exception:
        pass
    return None


def load_canonical_result(project_dir, wu, results):
    canonical_id = wu["canonical_resultid"]
    for res in results:
        if res["id"] != canonical_id:
            continue
        fname = extract_output_filename(res.get("xml_doc_out") or "")
        if not fname:
            continue
        path = upload_path(project_dir, fname)
        if not path.exists():
            log.warning("canonical file not found: %s", path)
            return None
        try:
            return json.loads(path.read_text())
        except Exception as e:
            log.error("parse error %s: %s", path, e)
            return None
    return None


def neon_mark_done(db_url, task_id, result):
    with get_neon(db_url) as conn:
        with conn.cursor() as cur:
            cur.execute("""
                UPDATE tasks
                SET status='done', result=%s, finished_time=NOW()
                WHERE id=%s AND status IN ('submitted', 'running', 'pending')
            """, (json.dumps(result), task_id))
        conn.commit()


def try_aggregate_shards(boinc, db_url, task_id, shard_total):
    """Агрегирует шарды если все собраны. Возвращает True если записал в Neon."""
    with boinc.cursor() as cur:
        cur.execute("""
            SELECT shard_index, transversals_found, backtracks,
                   wall_time_sec, host_name, n
            FROM shard_results
            WHERE task_id = %s
        """, (task_id,))
        rows = cur.fetchall()

    if len(rows) < shard_total:
        return False

    log.info("task %d: all %d shards collected, aggregating", task_id, shard_total)

    total_found = sum(r["transversals_found"] for r in rows)
    total_bt    = sum(r["backtracks"] for r in rows)
    max_elapsed = max(r["wall_time_sec"] for r in rows)
    n           = rows[0]["n"]
    node_ids    = ",".join(sorted(set(r["host_name"] for r in rows)))

    result = {
        "task_id":            str(task_id),
        "n":                  n,
        "shard_total":        shard_total,
        "transversals_found": total_found,
        "backtracks":         total_bt,
        "resources":          {"wall_time_sec": max_elapsed},
    }

    neon_mark_done(db_url, task_id, result)

    # обновляем скользящее среднее в system_perf
    with get_neon(db_url) as conn:
        with conn.cursor() as cur:
            cur.execute("""
                SELECT t.run_mode,
                       t.submitted_time,
                       MIN(ni.comp_finish_time) AS min_comp_finish
                FROM tasks t
                JOIN node_intervals ni ON ni.task_id = t.id
                WHERE t.id = %s
                  AND ni.system = 'boinc'
                  AND ni.is_canonical = TRUE
                  AND ni.comp_finish_time IS NOT NULL
                GROUP BY t.run_mode, t.submitted_time
            """, (task_id,))
            row = cur.fetchone()

        if row and row[1] and row[2]:
            run_mode = row[0] or "unknown"
            # от сабмита до первого освободившегося клиента
            new_sample = (row[2] - row[1]).total_seconds()
            with conn.cursor() as cur:
                cur.execute("""
                    INSERT INTO system_perf (n, run_mode, boinc_avg_sec, boinc_samples)
                    VALUES (%s, %s, %s, 1)
                    ON CONFLICT (n, run_mode) DO UPDATE SET
                        boinc_avg_sec = (COALESCE(system_perf.boinc_avg_sec, 0) * system_perf.boinc_samples
                                         + EXCLUDED.boinc_avg_sec)
                                        / (system_perf.boinc_samples + 1),
                        boinc_samples = system_perf.boinc_samples + 1,
                        updated_at    = NOW()
                """, (n, run_mode, new_sample))
            conn.commit()

    log.info("task %d: done  transversals=%d  wall=%.3fs  nodes=%s",
             task_id, total_found, max_elapsed, node_ids)
    return True


def assimilate_wu(boinc, project_dir, wu, results, db_url):
    wu_name = wu["name"]

    m = WU_RE.match(wu_name)
    if not m:
        log.warning("WU %s: cannot parse name, skipping", wu_name)
        return

    task_id     = int(m.group(1))
    shard_index = int(m.group(2))
    shard_total = int(m.group(3))

    data = load_canonical_result(project_dir, wu, results)
    if data is None:
        log.warning("WU %s: cannot load canonical result, shard will be missing", wu_name)
        return

    transversals = data.get("transversals_found", 0)
    backtracks   = data.get("backtracks", 0)
    elapsed      = data.get("resources", {}).get("wall_time_sec", 0.0)
    n            = data.get("n", 0)

    canonical_id = wu["canonical_resultid"]
    host_name = "unknown"
    for res in results:
        if res["id"] == canonical_id:
            host_name = res.get("host_name") or f"host_{res['hostid']}"
            break

    # шард в MySQL
    with boinc.cursor() as cur:
        cur.execute("""
            INSERT INTO shard_results
                (task_id, shard_index, shard_total, transversals_found,
                 backtracks, wall_time_sec, host_name, n)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
            ON DUPLICATE KEY UPDATE
                transversals_found = VALUES(transversals_found),
                backtracks         = VALUES(backtracks),
                wall_time_sec      = VALUES(wall_time_sec)
        """, (task_id, shard_index, shard_total, transversals,
              backtracks, elapsed, host_name, n))
    boinc.commit()

    # тайминги всех клиентов → node_intervals
    host_times = {}
    with get_neon(db_url) as neon_conn:
        with neon_conn.cursor() as cur:
            for res in results:
                rhost = res.get("host_name") or f"host_{res['hostid']}"
                is_canonical = (res["id"] == canonical_id)
                comp_start = comp_finish = num_cpu = None
                rtime = elapsed
                fname = extract_output_filename(res.get("xml_doc_out") or "")
                if fname:
                    rpath = upload_path(project_dir, fname)
                    if rpath.exists():
                        try:
                            rdata = json.loads(rpath.read_text())
                            rtime = rdata.get("resources", {}).get("wall_time_sec", 0.0) or elapsed
                            rhost = rdata.get("hostname") or rhost
                            comp_start  = rdata.get("comp_start_time")
                            comp_finish = rdata.get("comp_finish_time")
                            num_cpu     = rdata.get("resources", {}).get("num_cpu")
                        except Exception as e:
                            log.warning("result file parse error %s: %s", rpath, e)
                host_times[rhost] = rtime
                cur.execute("""
                    INSERT INTO node_intervals
                        (task_id, node_id, system, shard_index, shard_total,
                         comp_start_time, comp_finish_time, is_canonical, num_cpu)
                    VALUES (%s, %s, 'boinc', %s, %s, %s, %s, %s, %s)
                """, (task_id, rhost, shard_index, shard_total,
                      comp_start, comp_finish, is_canonical, num_cpu))
        neon_conn.commit()

    times_str = "  ".join(f"{h}={t:.3f}s" for h, t in host_times.items())
    log.info("WU %s: shard %d/%d  transversals=%d  canonical=%s  times=[%s]",
             wu_name, shard_index, shard_total, transversals, host_name, times_str)


def run(project_dir, db_url, poll_interval):
    log.info("started  project=%s  poll=%ds", project_dir, poll_interval)

    while True:
        try:
            boinc = get_boinc()

            with boinc.cursor() as cur:
                cur.execute("""
                    SELECT wu.id, wu.name, wu.canonical_resultid, wu.error_mask
                    FROM workunit wu
                    JOIN app ON app.id = wu.appid AND app.name = %s
                    WHERE wu.assimilate_state = 1
                    LIMIT 50
                """, (APP_NAME,))
                wus = cur.fetchall()

            aggregated_this_cycle = set()

            for wu in wus:
                if wu["error_mask"] != 0 or wu["canonical_resultid"] == 0:
                    log.warning("WU %s: failed (error_mask=%d), skipping",
                                wu["name"], wu["error_mask"])
                else:
                    with boinc.cursor() as cur:
                        cur.execute("""
                            SELECT r.id, r.hostid, r.xml_doc_out,
                                   r.elapsed_time,
                                   h.domain_name AS host_name
                            FROM result r
                            LEFT JOIN host h ON h.id = r.hostid
                            WHERE r.workunitid = %s
                              AND r.server_state = 5
                              AND r.outcome = 1
                        """, (wu["id"],))
                        results = cur.fetchall()

                    assimilate_wu(boinc, project_dir, wu, results, db_url)

                    m = WU_RE.match(wu["name"])
                    if m:
                        task_id     = int(m.group(1))
                        shard_total = int(m.group(3))
                        if task_id not in aggregated_this_cycle:
                            if try_aggregate_shards(boinc, db_url, task_id, shard_total):
                                aggregated_this_cycle.add(task_id)

                with boinc.cursor() as cur:
                    cur.execute(
                        "UPDATE workunit SET assimilate_state=2 WHERE id=%s",
                        (wu["id"],)
                    )
                boinc.commit()

            if wus:
                log.info("processed %d WU(s)", len(wus))
            boinc.close()

        except Exception as e:
            log.error("error: %s", e, exc_info=True)

        time.sleep(poll_interval)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--project-dir",   default="/home/boincadm/projects/test")
    parser.add_argument("--db-url",        required=True)
    parser.add_argument("--poll-interval", type=int, default=1)
    args = parser.parse_args()
    run(Path(args.project_dir), args.db_url, args.poll_interval)


if __name__ == "__main__":
    main()
