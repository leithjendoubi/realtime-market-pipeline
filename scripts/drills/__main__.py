"""Run one failure drill (spec §7, §13) on the host against the running stack.

    uv run python -m scripts.drills T1            # make drill T=T1
    uv run python -m scripts.drills T6 --from 2026-12-11T06:00:00Z --to 2026-12-11T07:00:00Z

Prints evidence before/after and saves it to docs/drills/<T>.txt. Exits 1 if any check fails.
Order: T6 first on a clean hour, then T7, T1, T2, T3, T5, T8, T9, T10, and T4 last.
"""

from __future__ import annotations

import argparse
import sys

from common.settings import load_settings
from scripts.drills import drills
from scripts.drills.common import Evidence
from streaming.lib.replay import parse_utc

TITLES = {
    "T1": "kill the candles job mid-batch, restart it",
    "T2": "stop the producer for 2 minutes",
    "T3": "inject malformed messages",
    "T4": "inject events 20 s and 5 min late",
    "T5": "restart the Kafka broker",
    "T6": "replay one closed hour from bronze",
    "T7": "find 20 planted bad sales among normal ones",
    "T8": "stop the producer for 3 minutes while sales continue",
    "T9": "kill the price checker while sales arrive",
    "T10": "send malformed and conflicting sales",
}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("drill", choices=sorted(TITLES))
    parser.add_argument("--from", dest="start", help="T6 only: hour start, e.g. ...T06:00:00Z")
    parser.add_argument("--to", dest="end", help="T6 only: hour end")
    args = parser.parse_args()
    s = load_settings()
    ev = Evidence(args.drill, TITLES[args.drill], s)
    try:
        if args.drill == "T6":
            drills.t6(
                ev,
                parse_utc(args.start) if args.start else None,
                parse_utc(args.end) if args.end else None,
            )
        else:
            getattr(drills, args.drill.lower())(ev)
    except Exception as exc:  # record the failure as evidence instead of losing the log
        ev.check(False, f"drill aborted: {type(exc).__name__}: {exc}")
        raise
    finally:
        ev.save()
    sys.exit(0 if ev.passed else 1)


if __name__ == "__main__":
    main()
