"""ClinicCal scheduler proof of concept.

Sections:
  1. Cron check
  2. Database
"""
import sqlite3
import sys

# The scheduler command that must be in the cron file.
# If it is missing, none of the 14 jobs ever start.
SCHEDULER_COMMAND = "schedule:run"

DB_PATH = "cliniccal.db"


# ---------------------------------------------------------------
# 1. CRON CHECK
# On 13 October the new server had no cron entry, so nothing ran
# for 3 days and there was no error. This check runs during the
# deploy, so a missing entry fails the deploy instead.
# ---------------------------------------------------------------

def check_cron(path):
    """Return True if the cron file has an active scheduler entry."""
    try:
        with open(path) as f:
            lines = f.readlines()
    except FileNotFoundError:
        return False

    for line in lines:
        line = line.strip()
        # Skip blank lines and comments. A commented-out entry never runs.
        if line == "" or line.startswith("#"):
            continue
        if SCHEDULER_COMMAND in line:
            return True
    return False


# ---------------------------------------------------------------
# 2. DATABASE
# All runs share one SQLite file. In the real system this would
# be MySQL. Times are stored as Unix seconds (time.time()), so
# comparing them is just comparing numbers.
# ---------------------------------------------------------------

def connect(path=DB_PATH):
    # timeout=10: if another process is writing, wait up to 10s
    # instead of failing straight away with "database is locked".
    # isolation_level=None: every statement is saved right away,
    # unless we start a transaction ourselves with BEGIN.
    return sqlite3.connect(path, timeout=10, isolation_level=None)


def create_tables(conn):
    # One row per invoice. status is "ready", "sending" or "sent".
    # claimed_by and claimed_at say which run took it and when,
    # so reconciliation can find invoices a crashed run left behind.
    conn.execute("""
        CREATE TABLE IF NOT EXISTS invoices (
            id         INTEGER PRIMARY KEY,
            status     TEXT NOT NULL DEFAULT 'ready',
            claimed_by TEXT,
            claimed_at REAL
        )
    """)
    # The job lock. name is the PRIMARY KEY, so there can only be
    # one row per job. That is what makes it a lock.
    conn.execute("""
        CREATE TABLE IF NOT EXISTS job_lock (
            name       TEXT PRIMARY KEY,
            run_id     TEXT NOT NULL,
            expires_at REAL NOT NULL
        )
    """)
    # One row per finished run. The monitor reads this table.
    conn.execute("""
        CREATE TABLE IF NOT EXISTS job_runs (
            run_id      TEXT PRIMARY KEY,
            status      TEXT NOT NULL,
            sent        INTEGER NOT NULL,
            waiting     INTEGER NOT NULL,
            finished_at REAL NOT NULL
        )
    """)


def seed_invoices(conn, count):
    """Start fresh with `count` invoices, all "ready"."""
    # One transaction for all inserts: much faster than one commit each.
    conn.execute("BEGIN")
    conn.execute("DELETE FROM invoices")
    for i in range(1, count + 1):
        conn.execute("INSERT INTO invoices (id) VALUES (?)", (i,))
    conn.execute("COMMIT")


def count_by_status(conn):
    """Return how many invoices are in each status, e.g. {"ready": 378}."""
    rows = conn.execute(
        "SELECT status, COUNT(*) FROM invoices GROUP BY status"
    ).fetchall()
    return dict(rows)


# ---------------------------------------------------------------
# COMMAND LINE
# ---------------------------------------------------------------

def main():
    if len(sys.argv) < 2:
        print("usage: python cliniccal.py check-cron <cron file>")
        print("       python cliniccal.py setup <number of invoices>")
        sys.exit(2)

    command = sys.argv[1]

    if command == "check-cron":
        path = sys.argv[2]
        if check_cron(path):
            print(f"OK: scheduler entry found in {path}")
        else:
            # Exit code 1 makes the deploy pipeline stop.
            print(f"ERROR: no active scheduler entry in {path}")
            sys.exit(1)

    if command == "setup":
        count = int(sys.argv[2])
        conn = connect()
        create_tables(conn)
        seed_invoices(conn, count)
        print(f"Created {DB_PATH}: {count_by_status(conn)}")


if __name__ == "__main__":
    main()
