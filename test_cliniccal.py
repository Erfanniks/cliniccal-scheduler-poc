import multiprocessing
import os
import time

import cliniccal


def make_db(tmp_path, invoices):
    """Create a fresh test database with `invoices` ready invoices."""
    path = str(tmp_path / "test.db")
    conn = cliniccal.connect(path)
    cliniccal.create_tables(conn)
    cliniccal.seed_invoices(conn, invoices)
    return path, conn


def run_two_processes(target, db_path, **kwargs):
    """Start `target` in two real processes, each with its own connection.

    A barrier makes both processes reach the same point before either
    goes on, so they really run at the same time.
    """
    ctx = multiprocessing.get_context("spawn")
    barrier = ctx.Barrier(2)
    kwargs = dict(kwargs, db_path=db_path, barrier=barrier)
    processes = [ctx.Process(target=target, kwargs=kwargs) for _ in range(2)]
    for p in processes:
        p.start()
    for p in processes:
        p.join(timeout=60)
        assert p.exitcode == 0


# --- Cron check ---

def test_cron_ok(tmp_path):
    cron = tmp_path / "crontab"
    cron.write_text("* * * * * cd /var/www && php artisan schedule:run\n")
    assert cliniccal.check_cron(cron)


def test_cron_missing_file(tmp_path):
    assert not cliniccal.check_cron(tmp_path / "does-not-exist")


def test_cron_empty_file(tmp_path):
    cron = tmp_path / "crontab"
    cron.write_text("")
    assert not cliniccal.check_cron(cron)


def test_cron_commented_out(tmp_path):
    cron = tmp_path / "crontab"
    cron.write_text("# * * * * * cd /var/www && php artisan schedule:run\n")
    assert not cliniccal.check_cron(cron)


def test_cron_sample_file_passes():
    sample = os.path.join(os.path.dirname(__file__), "crontab")
    assert cliniccal.check_cron(sample)


# --- Race condition ---

def test_two_runs_with_lock_send_each_invoice_once(tmp_path):
    db_path, conn = make_db(tmp_path, 378)
    run_two_processes(cliniccal.run_job, db_path)

    counts = cliniccal.send_counts(conn)
    assert len(counts) == 378
    assert set(counts.values()) == {1}
    # Only one run got the lock; the other skipped and wrote no report.
    assert conn.execute("SELECT COUNT(*) FROM job_runs").fetchone()[0] == 1


def test_two_runs_without_lock_still_send_each_invoice_once(tmp_path):
    # Turn the lock off to prove the claim protects us by itself.
    db_path, conn = make_db(tmp_path, 378)
    run_two_processes(cliniccal.run_job, db_path, use_lock=False)

    counts = cliniccal.send_counts(conn)
    assert len(counts) == 378
    assert set(counts.values()) == {1}
    # Both runs really sent invoices, so they really ran at the same time.
    runs = conn.execute("SELECT COUNT(DISTINCT claimed_by) FROM invoices").fetchone()[0]
    assert runs == 2


def test_unsafe_version_sends_duplicates(tmp_path):
    db_path, conn = make_db(tmp_path, 20)
    run_two_processes(cliniccal.run_job_unsafe, db_path)

    # Both runs read all 20 before either updated, so every invoice went twice.
    counts = cliniccal.send_counts(conn)
    assert len(counts) == 20
    assert set(counts.values()) == {2}


def test_lock_blocks_second_run_until_it_expires(tmp_path):
    db_path, conn = make_db(tmp_path, 0)
    assert cliniccal.acquire_lock(conn, "run-a", lease_seconds=0.2)
    assert not cliniccal.acquire_lock(conn, "run-b", lease_seconds=0.2)
    time.sleep(0.3)
    assert cliniccal.acquire_lock(conn, "run-b", lease_seconds=0.2)


# --- Failure and recovery ---

def test_timeout_after_48_then_next_run_sends_only_the_rest(tmp_path):
    db_path, conn = make_db(tmp_path, 378)

    assert cliniccal.run_job(db_path, timeout_after=48) == "failed"
    sent, waiting = conn.execute("SELECT sent, waiting FROM job_runs").fetchone()
    assert (sent, waiting) == (48, 330)

    assert cliniccal.run_job(db_path) == "success"
    last_sent = conn.execute(
        "SELECT sent FROM job_runs ORDER BY finished_at DESC LIMIT 1"
    ).fetchone()[0]
    assert last_sent == 330

    counts = cliniccal.send_counts(conn)
    assert len(counts) == 378
    assert set(counts.values()) == {1}


def test_crash_after_send_does_not_send_twice(tmp_path):
    db_path, conn = make_db(tmp_path, 10)

    # Crash after invoice 3 was emailed but before it was marked "sent".
    ctx = multiprocessing.get_context("spawn")
    p = ctx.Process(
        target=cliniccal.run_job,
        kwargs=dict(db_path=db_path, lease_seconds=1, crash_after_sending=3),
    )
    p.start()
    p.join(timeout=30)
    assert p.exitcode == 1
    assert cliniccal.count_by_status(conn) == {"sent": 2, "sending": 1, "ready": 7}

    # The crashed run still holds the lock, so a new run must wait.
    assert cliniccal.run_job(db_path, lease_seconds=1) == "skipped"

    # After the lease, the next run reconciles invoice 3 and sends the rest.
    time.sleep(1.1)
    assert cliniccal.run_job(db_path, lease_seconds=1) == "success"
    counts = cliniccal.send_counts(conn)
    assert len(counts) == 10
    assert set(counts.values()) == {1}


def test_reconcile_does_not_touch_a_live_run(tmp_path):
    db_path, conn = make_db(tmp_path, 1)
    # A live run claimed invoice 1 just now and has not finished.
    assert cliniccal.claim_next_invoice(conn, "live-run") == 1
    cliniccal.reconcile(conn, "other-run")
    assert cliniccal.count_by_status(conn) == {"sending": 1}


# --- Monitor ---

def test_monitor_alerts_if_job_never_ran(tmp_path):
    db_path, conn = make_db(tmp_path, 5)
    assert "never reported" in cliniccal.check_monitor(conn)


def test_monitor_alerts_if_job_failed(tmp_path):
    db_path, conn = make_db(tmp_path, 378)
    cliniccal.run_job(db_path, timeout_after=48)
    assert "failed" in cliniccal.check_monitor(conn)


def test_monitor_alerts_if_last_success_is_too_old(tmp_path):
    db_path, conn = make_db(tmp_path, 0)
    two_days_ago = time.time() - 2 * 24 * 3600
    conn.execute(
        "INSERT INTO job_runs VALUES ('old-run', 'success', 0, 0, ?)", (two_days_ago,)
    )
    assert "has not succeeded" in cliniccal.check_monitor(conn)


def test_monitor_ok_after_success(tmp_path):
    db_path, conn = make_db(tmp_path, 5)
    assert cliniccal.run_job(db_path) == "success"
    assert cliniccal.check_monitor(conn) is None


def test_zero_sent_zero_waiting_is_fine(tmp_path):
    db_path, conn = make_db(tmp_path, 0)
    assert cliniccal.run_job(db_path) == "success"
    assert cliniccal.check_monitor(conn) is None
