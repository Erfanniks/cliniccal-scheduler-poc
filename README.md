# ClinicCal scheduler: proof of concept

A small demo for the ClinicCal take-home task. It is not a real product.
It uses Python 3 and SQLite only (plus pytest for the tests).

## What it shows

ClinicCal has one scheduler server that runs 14 jobs. Two things went wrong:

- **13 October:** a deploy replaced the server without a cron entry.
  Nothing ran for three days and there was no error.
- **8 October:** the invoice job stopped when the email provider timed out.
  48 invoices were sent and about 330 were left waiting.

This project shows the fixes from my design:

| Problem | Fix in this demo |
|---|---|
| Missing cron entry | `check-cron` fails the deploy if the entry is missing, empty or commented out |
| Job fails or never runs, and nobody knows | Every run writes "success" or "failed"; `monitor` alerts on failed, never ran, or no success in 24 hours |
| Job stops halfway | Each invoice goes `ready` → `sending` → `sent`; the next run reconciles stuck invoices and sends only the rest |
| **Two runs at the same time send twice** | A lock, **and** each invoice is claimed in one database step |

The main thing I wanted to prove is the last one: **if two schedulers run at
the same time, no invoice is sent twice.**

## How to run it

```bash
# Demo of 8 October: timeout after 48 of 378 invoices, then recovery
python3 cliniccal.py demo

# Tests
python3 -m venv .venv
.venv/bin/pip install pytest
.venv/bin/python -m pytest -v
```

Other commands:

```bash
python3 cliniccal.py check-cron crontab   # exit 1 if the scheduler entry is missing
python3 cliniccal.py setup 378            # new database with 378 ready invoices
python3 cliniccal.py run                  # run the invoice job once
python3 cliniccal.py monitor              # print OK or ALERT (exit 1 on alert)
```

## Files

```
cliniccal-poc/
├── crontab              # sample cron file with the scheduler entry
├── cliniccal.py         # all the code, in 9 short sections
├── test_cliniccal.py    # 17 tests
└── README.md
```

`cliniccal.py` sections: cron check, database, fake email provider, logging,
job lock, invoice job (safe and unsafe), reconciliation, monitor, demo.

## Why I picked this part

Race conditions are easy to miss. The code looks correct, normal tests pass,
and the bug only shows up when two things happen at the same moment, for
example after a deploy where the old and the new server both run the
scheduler. When it does happen, a patient gets the same invoice twice, or in
a payment job, is charged twice. That is worse than a job that doesn't run,
because you can't undo an email or a charge.

## The race condition in simple words

The unsafe way is "read first, update later":

1. Run A reads the ready invoices: 1, 2, 3.
2. Run B reads the ready invoices: also 1, 2, 3, because A hasn't updated anything yet.
3. Run A sends 1, 2, 3 and marks them sent.
4. Run B sends 1, 2, 3 and marks them sent.
5. Every invoice was sent **twice**.

The safe way makes the check and the change **one** database step:

```sql
UPDATE invoices SET status = 'sending' WHERE id = ? AND status = 'ready'
```

If A and B both try invoice 1, the database runs one UPDATE first. The second
one finds the status is no longer `ready`, changes 0 rows, and moves on to the
next invoice. Checking `rowcount` tells each run whether it won.

There are two protections, and the tests prove each one works by itself:

- **The lock** stops a second run from starting at all. It expires after 60
  seconds, so a crashed run can't block the job forever.
- **The claim** makes sure that even if two runs do work at the same time
  (for example, if the lock expired too early), each invoice is taken once.

The test for the unsafe version uses a barrier: both processes wait until
both have read the list. So the duplicates happen every time, not only
sometimes.

## What is simplified

- **SQLite instead of MySQL.** The real system would use Laravel and MySQL.
  The claim works the same way there (`UPDATE ... WHERE status = 'ready'`
  and check the affected rows).
- **A database lock instead of Redis.** The real system would use a Redis
  lock (for example Laravel's `Cache::lock()` or `withoutOverlapping()`).
- **The fake provider is a table** in the same database. A real provider
  would be asked through its API, for example by searching for a message
  ID we sent with the email.
- **The monitor is a script**, standing in for Sentry Crons. It prints an
  alert instead of paging someone.
- **No real emails, web server, Docker or Sentry.**
- **One job, not 14.** The same pattern would apply to the others.

## What I would do next

- Renew the lock while a long run is still working, instead of a fixed 60 seconds.
- Make the cron check also check the schedule (`* * * * *`), not only that
  the command is there.
- Send an idempotency key with each email, so the provider itself rejects a
  duplicate as a last line of defence.
- Run the tests in CI on every pull request.
