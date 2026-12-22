"""Provision a separate login for the two local reporting services."""

import gzip
import json
import secrets
from pathlib import Path

from psycopg import sql

from taxiflow.adapters.bootstrap import connect

password_file = Path("/report/password")
password = password_file.read_text() if password_file.exists() else secrets.token_hex(32)
with connect() as db:
    if not db.execute("SELECT 1 FROM pg_roles WHERE rolname='taxiflow_reader'").fetchone():
        db.execute("CREATE ROLE taxiflow_reader LOGIN")
    db.execute(sql.SQL("ALTER ROLE taxiflow_reader PASSWORD {}").format(sql.Literal(password)))
    db.execute("ALTER ROLE taxiflow_reader SET default_transaction_read_only = on")
    db.execute("""CREATE OR REPLACE VIEW report_outcomes AS
        SELECT (SELECT count(*) FROM late_events) AS late,
               (SELECT count(*) FROM dead_letter_events) AS invalid""")
    with gzip.open("/app/data/sample/trips.jsonl.gz", "rt") as stream:
        zones = {row["zone_id"]: row["zone_name"] for row in map(json.loads, stream)}
    db.execute("CREATE TABLE IF NOT EXISTS report_zones (zone_id int PRIMARY KEY, name text)")
    with db.cursor() as cur:
        cur.executemany(
            "INSERT INTO report_zones VALUES (%s,%s) ON CONFLICT (zone_id) "
            "DO UPDATE SET name=excluded.name",
            list(zones.items()),
        )
    db.execute(
        "GRANT SELECT ON window_aggregates, report_outcomes, report_zones TO taxiflow_reader"
    )
password_file.write_text(password)
password_file.chmod(0o444)
