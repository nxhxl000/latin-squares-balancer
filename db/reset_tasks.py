#!/usr/bin/env python3
"""Reset all tasks to pending status."""
import os
from pathlib import Path
from dotenv import load_dotenv
import psycopg2

load_dotenv(Path(__file__).parent.parent / ".env")

conn = psycopg2.connect(os.environ["DATABASE_URL"])
cur = conn.cursor()
cur.execute("""
    UPDATE tasks SET
        status        = 'pending',
        assigned_to   = NULL,
        run_mode      = NULL,
        error_msg     = NULL,
        result        = NULL,
        assigned_time  = NULL,
        submitted_time = NULL,
        finished_time  = NULL
""")
conn.commit()
print(f"Reset: {cur.rowcount} tasks")
cur.close()
conn.close()
