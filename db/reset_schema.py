#!/usr/bin/env python3
"""Drop all tables and recreate schema from schema.sql."""
import os
from pathlib import Path
from dotenv import load_dotenv
import psycopg2

load_dotenv(Path(__file__).parent.parent / ".env")

conn = psycopg2.connect(os.environ["DATABASE_URL"])
conn.autocommit = True
cur = conn.cursor()

cur.execute("""
    DROP TABLE IF EXISTS
        mols_task_stats, boinc_task_stats, task_stats,
        mols_tasks, tasks, boinc_nodes, benchmarks
    CASCADE
""")
print("Dropped old tables.")

schema = (Path(__file__).parent / "schema.sql").read_text()
cur.execute(schema)
print("Schema created successfully.")

cur.close()
conn.close()
