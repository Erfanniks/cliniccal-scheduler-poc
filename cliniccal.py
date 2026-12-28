"""ClinicCal scheduler proof of concept.

Sections:
  1. Cron check
"""
import sys

# The scheduler command that must be in the cron file.
# If it is missing, none of the 14 jobs ever start.
SCHEDULER_COMMAND = "schedule:run"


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
# COMMAND LINE
# ---------------------------------------------------------------

def main():
    if len(sys.argv) < 2:
        print("usage: python cliniccal.py check-cron <cron file>")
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


if __name__ == "__main__":
    main()
