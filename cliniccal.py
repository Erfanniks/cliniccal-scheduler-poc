"""ClinicCal scheduler proof of concept.

Sections:
  1. Cron check
  2. Database
  3. Fake email provider
  4. Logging
  5. Job lock
  6. Invoice job (safe version and unsafe version)
  7. Reconciliation
  8. Monitor
  9. Demo and command line
"""
import os
import sqlite3
import sys
import time
import uuid

# The scheduler command that must be in the cron file.
# If it is missing, none of the 14 jobs ever start.
SCHEDULER_COMMAND = "schedule:run"

DB_PATH = "cliniccal.db"
JOB_NAME = "send-invoices"

# How long a run may hold the lock. If a run crashes, the lock is
# free again after this. It must be longer than a normal run.
LEASE_SECONDS = 60

# Invoices go out every night, so we expect a success at least once a day.
MONITOR_MAX_AGE = 24 * 60 * 60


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
    conn = sqlite3.connect(path, timeout=10, isolation_level=None)
    # WAL mode: readers don't block the writer, and with
    # synchronous=NORMAL a commit doesn't wait for the disk each time.
    # Without this, every small commit is slow on a real disk.
    conn.execute("PRAGMA journal_mode = WAL")
    conn.execute("PRAGMA synchronous = NORMAL")
    return conn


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
    # The fake email provider's own records (see section 3).
    # No UNIQUE on invoice_id, so we can see it if one is sent twice.
    conn.execute("""
        CREATE TABLE IF NOT EXISTS provider_sent (
            invoice_id INTEGER NOT NULL,
            sent_at    REAL NOT NULL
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
# 3. FAKE EMAIL PROVIDER
# Stands in for the real email API. It saves every email it sends,
# so we can count duplicates and ask "did invoice X go out?".
# It uses the same SQLite file so that all processes see it.
# ---------------------------------------------------------------

def send_email(conn, invoice_id, timeout_after=None):
    # timeout_after=N: the provider has a problem after N emails,
    # like the email provider on 8 October.
    if timeout_after is not None:
        total = conn.execute("SELECT COUNT(*) FROM provider_sent").fetchone()[0]
        if total >= timeout_after:
            raise TimeoutError("email provider timed out")

    time.sleep(0.001)  # pretend this is a network call
    conn.execute(
        "INSERT INTO provider_sent (invoice_id, sent_at) VALUES (?, ?)",
        (invoice_id, time.time()),
    )


def was_sent(conn, invoice_id):
    """Ask the provider if it sent this invoice. Used by reconciliation."""
    row = conn.execute(
        "SELECT 1 FROM provider_sent WHERE invoice_id = ?", (invoice_id,)
    ).fetchone()
    return row is not None


def send_counts(conn):
    """Return {invoice_id: number of times sent}. Used to find duplicates."""
    rows = conn.execute(
        "SELECT invoice_id, COUNT(*) FROM provider_sent GROUP BY invoice_id"
    ).fetchall()
    return dict(rows)


# ---------------------------------------------------------------
# 4. LOGGING
# Every line has the run ID, so we can follow one run even when
# two run at the same time. We only log IDs and counts, never
# names or email addresses (no personal data in logs).
# ---------------------------------------------------------------

def new_run_id():
    return uuid.uuid4().hex[:8]


def log(run_id, message):
    # flush=True so lines show up straight away, even from child processes.
    print(f"{time.strftime('%H:%M:%S')} run={run_id} {message}", flush=True)


# ---------------------------------------------------------------
# 5. JOB LOCK
# Only one run of the job may work at a time. In the real system
# this would be a Redis lock. The lock expires, so a crashed run
# can't block the job forever.
# ---------------------------------------------------------------

def acquire_lock(conn, run_id, lease_seconds=LEASE_SECONDS):
    """Try to take the lock. Return True if we got it."""
    now = time.time()
    # Remove the lock only if it has expired (its run probably crashed).
    conn.execute(
        "DELETE FROM job_lock WHERE name = ? AND expires_at < ?",
        (JOB_NAME, now),
    )
    try:
        # name is the PRIMARY KEY, so if two runs INSERT at the same
        # moment, the database lets only one of them win.
        conn.execute(
            "INSERT INTO job_lock (name, run_id, expires_at) VALUES (?, ?, ?)",
            (JOB_NAME, run_id, now + lease_seconds),
        )
        return True
    except sqlite3.IntegrityError:
        return False  # another run holds the lock


def release_lock(conn, run_id):
    # Only delete our own lock, never another run's.
    conn.execute(
        "DELETE FROM job_lock WHERE name = ? AND run_id = ?", (JOB_NAME, run_id)
    )


# ---------------------------------------------------------------
# 6. INVOICE JOB
# ---------------------------------------------------------------

def claim_next_invoice(conn, run_id):
    """Move one invoice from "ready" to "sending". Return its ID, or None."""
    while True:
        row = conn.execute(
            "SELECT id FROM invoices WHERE status = 'ready' ORDER BY id LIMIT 1"
        ).fetchone()
        if row is None:
            return None  # nothing left to send
        invoice_id = row[0]

        # This UPDATE is the claim. "AND status = 'ready'" means it only
        # works if nobody took the invoice since our SELECT. The database
        # runs the check and the change as one step.
        cursor = conn.execute(
            "UPDATE invoices SET status = 'sending', claimed_by = ?, claimed_at = ? "
            "WHERE id = ? AND status = 'ready'",
            (run_id, time.time(), invoice_id),
        )
        if cursor.rowcount == 1:
            return invoice_id  # we won this invoice
        # rowcount 0: another run took it first. Try the next one.


def mark_sent(conn, invoice_id):
    conn.execute("UPDATE invoices SET status = 'sent' WHERE id = ?", (invoice_id,))


def count_waiting(conn):
    return conn.execute(
        "SELECT COUNT(*) FROM invoices WHERE status IN ('ready', 'sending')"
    ).fetchone()[0]


def run_job(db_path=DB_PATH, timeout_after=None, use_lock=True,
            lease_seconds=LEASE_SECONDS, crash_after_sending=None, barrier=None):
    """Send all ready invoices. Return "success", "failed" or "skipped".

    The last three arguments are only for tests:
    use_lock=False tests the claim without the lock,
    crash_after_sending=N kills the process after the Nth email,
    barrier makes two processes start at the same moment.
    """
    run_id = new_run_id()
    conn = connect(db_path)
    if barrier is not None:
        barrier.wait()

    if use_lock and not acquire_lock(conn, run_id, lease_seconds):
        log(run_id, "another run holds the lock, skipping")
        return "skipped"

    try:
        log(run_id, "started")
        # First fix anything an earlier run left in "sending".
        reconcile(conn, run_id, lease_seconds)

        sent = 0
        while True:
            invoice_id = claim_next_invoice(conn, run_id)
            if invoice_id is None:
                break
            try:
                send_email(conn, invoice_id, timeout_after)
            except TimeoutError:
                # We don't know if this email went out, so we leave it in
                # "sending". Reconciliation will ask the provider later.
                log(run_id, f"provider timeout on invoice {invoice_id}, stopping")
                break

            if crash_after_sending is not None and sent + 1 == crash_after_sending:
                # Tests only: die after the email but before marking it sent.
                log(run_id, f"simulating crash after sending invoice {invoice_id}")
                os._exit(1)

            mark_sent(conn, invoice_id)
            sent += 1

        # Report "failed" if anything is left, so the monitor can alert.
        waiting = count_waiting(conn)
        status = "success" if waiting == 0 else "failed"
        conn.execute(
            "INSERT INTO job_runs (run_id, status, sent, waiting, finished_at) "
            "VALUES (?, ?, ?, ?, ?)",
            (run_id, status, sent, waiting, time.time()),
        )
        log(run_id, f"finished status={status} sent={sent} waiting={waiting}")
        return status
    finally:
        if use_lock:
            release_lock(conn, run_id)


def run_job_unsafe(db_path=DB_PATH, barrier=None):
    """DO NOT USE. Shows the bug: read first, update later.

    Between the SELECT and the UPDATE another run can read the same
    invoices, and then both send them.
    """
    run_id = new_run_id()
    conn = connect(db_path)
    rows = conn.execute("SELECT id FROM invoices WHERE status = 'ready'").fetchall()

    if barrier is not None:
        # Tests only: wait until both runs have read the list, so the
        # bad timing happens every time instead of only sometimes.
        barrier.wait()

    for (invoice_id,) in rows:
        send_email(conn, invoice_id)
        conn.execute("UPDATE invoices SET status = 'sent' WHERE id = ?", (invoice_id,))
    log(run_id, f"unsafe run sent {len(rows)}")


# ---------------------------------------------------------------
# 7. RECONCILIATION
# After a crash or timeout, some invoices are stuck in "sending".
# We ask the provider if each email went out, and only redo the
# missing ones.
# ---------------------------------------------------------------

def reconcile(conn, run_id, lease_seconds=LEASE_SECONDS):
    now = time.time()
    # Only touch "sending" invoices whose run is no longer alive:
    # either that run has finished (it is in job_runs), or it claimed
    # the invoice longer ago than the lease (it probably crashed).
    # This way we never take an invoice a live run is still sending.
    rows = conn.execute(
        "SELECT id FROM invoices WHERE status = 'sending' "
        "AND (claimed_by IN (SELECT run_id FROM job_runs) OR claimed_at < ?)",
        (now - lease_seconds,),
    ).fetchall()

    for (invoice_id,) in rows:
        new_status = "sent" if was_sent(conn, invoice_id) else "ready"
        conn.execute(
            "UPDATE invoices SET status = ?, claimed_by = NULL, claimed_at = NULL "
            "WHERE id = ? AND status = 'sending'",
            (new_status, invoice_id),
        )
        log(run_id, f"reconciled invoice {invoice_id} -> {new_status}")


# ---------------------------------------------------------------
# 8. MONITOR
# A separate check that stands in for Sentry Crons. If the job
# never ran (like 13 October) or ran but failed (like 8 October),
# we want an alert, not silence.
# ---------------------------------------------------------------

def check_monitor(conn, max_age=MONITOR_MAX_AGE):
    """Return an alert message, or None if everything is fine."""
    row = conn.execute(
        "SELECT run_id, status, sent, waiting, finished_at FROM job_runs "
        "ORDER BY finished_at DESC LIMIT 1"
    ).fetchone()
    if row is None:
        return f"ALERT: {JOB_NAME} has never reported"

    run_id, status, sent, waiting, finished_at = row
    if status != "success":
        return f"ALERT: {JOB_NAME} run {run_id} failed (sent={sent}, waiting={waiting})"
    if time.time() - finished_at > max_age:
        hours = (time.time() - finished_at) / 3600
        return f"ALERT: {JOB_NAME} has not succeeded for {hours:.0f} hours"
    return None


def print_monitor(conn):
    alert = check_monitor(conn)
    print(alert if alert else f"OK: {JOB_NAME} last run succeeded")
    return alert


# ---------------------------------------------------------------
# 9. DEMO AND COMMAND LINE
# ---------------------------------------------------------------

def demo():
    """Replay 8 October: timeout after 48 of 378 invoices, then recovery."""
    # Start from an empty database (WAL mode also makes -wal and -shm files).
    for path in (DB_PATH, DB_PATH + "-wal", DB_PATH + "-shm"):
        if os.path.exists(path):
            os.remove(path)
    conn = connect()
    create_tables(conn)
    seed_invoices(conn, 378)

    print("\n== 8 October: 378 invoices, provider times out after 48 ==")
    run_job(timeout_after=48)
    print("invoices:", count_by_status(conn))
    print_monitor(conn)

    print("\n== Next run: provider works again ==")
    run_job()
    print("invoices:", count_by_status(conn))
    print_monitor(conn)

    counts = send_counts(conn)
    duplicates = sum(1 for c in counts.values() if c > 1)
    print(f"\nemails sent: {sum(counts.values())}, "
          f"invoices sent more than once: {duplicates}")


def main():
    if len(sys.argv) < 2:
        print("usage: python cliniccal.py check-cron <cron file>")
        print("       python cliniccal.py setup <number of invoices>")
        print("       python cliniccal.py run")
        print("       python cliniccal.py monitor")
        print("       python cliniccal.py demo")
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

    if command == "run":
        conn = connect()
        create_tables(conn)
        if run_job() == "failed":
            sys.exit(1)

    if command == "monitor":
        conn = connect()
        create_tables(conn)
        if print_monitor(conn):
            sys.exit(1)

    if command == "demo":
        demo()


if __name__ == "__main__":
    main()
