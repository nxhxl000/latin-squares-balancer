#!/usr/bin/env python3
"""
Кастомный валидатор: сравнивает transversals_found между results одного WU.
Консенсус >= min_quorum → canonical, иначе error_mask |= 16.
"""
import argparse
import json
import logging
import subprocess
import time
import xml.etree.ElementTree as ET
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import pymysql
import pymysql.cursors

_MSK = ZoneInfo("Europe/Moscow")

BOINC_DB = dict(
    host="localhost", user="boincadm", password="foobar99", db="test",
    cursorclass=pymysql.cursors.DictCursor
)
APP_NAME = "transversal"

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [validator] %(message)s",
    datefmt="%H:%M:%S",
)
logging.Formatter.converter = lambda *_: datetime.now(_MSK).timetuple()
log = logging.getLogger(__name__)


def get_boinc():
    conn = pymysql.connect(**BOINC_DB)
    conn.autocommit = False
    return conn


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


def load_transversals(project_dir, result):
    """None если файл недоступен."""
    fname = extract_output_filename(result.get("xml_doc_out") or "")
    if not fname:
        return None
    path = upload_path(project_dir, fname)
    if not path.exists():
        return None
    try:
        data = json.loads(path.read_text())
        return int(data.get("transversals_found", -1))
    except Exception as e:
        log.warning("parse error %s: %s", path, e)
        return None


def validate_wu(boinc, project_dir, wu, results):
    wu_id = wu["id"]
    wu_name = wu["name"]
    min_quorum = wu["min_quorum"]

    parsed = []
    for res in results:
        count = load_transversals(project_dir, res)
        parsed.append((res, count))
        log.info("WU %s  result %d  host=%s  transversals=%s",
                 wu_name, res["id"], res.get("host_name", "?"), count)

    groups = {}
    skipped = []
    for res, count in parsed:
        if count is None:
            skipped.append(res)
        else:
            groups.setdefault(count, []).append(res)

    best_count = None
    best_group = []
    for count, group in groups.items():
        if len(group) >= min_quorum and len(group) > len(best_group):
            best_count = count
            best_group = group

    with boinc.cursor() as cur:
        if best_group:
            canonical = best_group[0]
            cur.execute(
                "UPDATE workunit SET canonical_resultid=%s, need_validate=0, transition_time=0 WHERE id=%s",
                (canonical["id"], wu_id)
            )
            for res in best_group:
                cur.execute("UPDATE result SET validate_state=1 WHERE id=%s", (res["id"],))
            invalid = [r for r, _ in parsed if r not in best_group]
            for res in invalid:
                cur.execute("UPDATE result SET validate_state=2 WHERE id=%s", (res["id"],))
            log.info("WU %s: VALID  canonical=result_%d  transversals=%d  "
                     "valid=%d  invalid=%d  skipped=%d",
                     wu_name, canonical["id"], best_count,
                     len(best_group), len(invalid), len(skipped))
        else:
            cur.execute(
                "UPDATE workunit SET need_validate=0, transition_time=0, error_mask=error_mask|16 WHERE id=%s",
                (wu_id,)
            )
            for res, _ in parsed:
                cur.execute("UPDATE result SET validate_state=2 WHERE id=%s", (res["id"],))
            counts_str = ", ".join(f"result_{r['id']}={c}" for r, c in parsed)
            log.warning("WU %s: INVALID — no consensus  counts=[%s]", wu_name, counts_str)

    boinc.commit()


def run(project_dir, poll_interval):
    log.info("started  project=%s  poll=%ds", project_dir, poll_interval)

    while True:
        try:
            boinc = get_boinc()
            with boinc.cursor() as cur:
                cur.execute("""
                    SELECT wu.id, wu.name, wu.min_quorum
                    FROM workunit wu
                    JOIN app ON app.id = wu.appid AND app.name = %s
                    WHERE wu.need_validate = 1
                      AND wu.canonical_resultid = 0
                    LIMIT 50
                """, (APP_NAME,))
                wus = cur.fetchall()

            for wu in wus:
                with boinc.cursor() as cur:
                    cur.execute("""
                        SELECT r.id, r.hostid, r.xml_doc_out,
                               h.domain_name AS host_name
                        FROM result r
                        LEFT JOIN host h ON h.id = r.hostid
                        WHERE r.workunitid = %s
                          AND r.server_state = 5
                          AND r.outcome = 1
                    """, (wu["id"],))
                    results = cur.fetchall()

                if not results:
                    log.warning("WU %s: need_validate=1 but no success results", wu["name"])
                    continue

                validate_wu(boinc, project_dir, wu, results)

            if wus:
                log.info("validated %d WU(s)", len(wus))
            boinc.close()

        except Exception as e:
            log.error("error: %s", e, exc_info=True)

        time.sleep(poll_interval)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--project-dir", default="/home/boincadm/projects/test")
    parser.add_argument("--poll-interval", type=int, default=5)
    args = parser.parse_args()
    run(Path(args.project_dir), args.poll_interval)


if __name__ == "__main__":
    main()
