"""Run every failure drill in order, stop at the first failure, then rebuild drills.md.

    uv run python -m scripts.drills.run_all        # make drills

Order: T6 on a clean closed hour first, then T7, T1, T2, T3, T5, T8, T9, T10, and T4 last,
because the late T4 injections make their minute differ in replay by design.
"""

from __future__ import annotations

import subprocess
import sys

from scripts.drills import report

ORDER = ("T6", "T7", "T1", "T2", "T3", "T5", "T8", "T9", "T10", "T4")


def main() -> int:
    code = 0
    for name in ORDER:
        print(f"\n######## {name}", flush=True)
        proc = subprocess.run(
            [sys.executable, "-m", "scripts.drills", name], cwd=report.REPO, check=False
        )
        if proc.returncode != 0:
            print(f"{name} failed (exit {proc.returncode}); stopping.", flush=True)
            code = proc.returncode
            break
    report.main()
    return code


if __name__ == "__main__":
    sys.exit(main())
