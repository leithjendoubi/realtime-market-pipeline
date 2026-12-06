"""Start the Compose stack and wait until it is really ready.

`docker compose up --wait` treats any exited container as a failure, including one-shot init jobs
(kafka-init, seaweedfs-init) that exit 0 by design. This waits for what we actually need: every
long-running service healthy (or running, if it has no healthcheck) and every one-shot exited 0.

    uv run python -m scripts.stack up [--compose "docker compose -p x"] [--profile app] [svc ...]
"""

from __future__ import annotations

import argparse
import json
import shlex
import subprocess
import sys
import time
from dataclasses import dataclass

ONE_SHOT = {"kafka-init", "seaweedfs-init"}


@dataclass(frozen=True)
class ServiceState:
    service: str
    state: str  # running / exited / created / restarting ...
    health: str  # healthy / unhealthy / starting / "" (no healthcheck)
    exit_code: int


def parse_ps(output: str) -> list[ServiceState]:
    """Parse `docker compose ps -a --format json` (one JSON object per line, or one JSON array)."""
    output = output.strip()
    if not output:
        return []
    rows = (
        json.loads(output)
        if output.startswith("[")
        else [json.loads(line) for line in output.splitlines() if line.strip()]
    )
    return [
        ServiceState(
            service=r["Service"],
            state=r.get("State", ""),
            health=r.get("Health", "") or "",
            exit_code=int(r.get("ExitCode", 0) or 0),
        )
        for r in rows
    ]


def evaluate(states: list[ServiceState]) -> tuple[bool, list[str], list[str]]:
    """Return (all_ready, waiting_on, failed)."""
    waiting: list[str] = []
    failed: list[str] = []
    for s in states:
        if s.service in ONE_SHOT:
            if s.state == "exited":
                if s.exit_code != 0:
                    failed.append(f"{s.service} exited {s.exit_code}")
            else:
                waiting.append(f"{s.service} {s.state}")
        elif s.state == "exited":
            failed.append(f"{s.service} exited {s.exit_code}")
        elif s.health == "unhealthy":
            waiting.append(f"{s.service} unhealthy")
        elif s.state != "running" or s.health not in ("healthy", ""):
            waiting.append(f"{s.service} {s.state}/{s.health or '-'}")
    return (not waiting and not failed and bool(states)), waiting, failed


def run(cmd: list[str]) -> subprocess.CompletedProcess[str]:
    return subprocess.run(cmd, check=False, capture_output=True, text=True)


def up(compose: list[str], profiles: list[str], services: list[str], timeout_s: float) -> int:
    prof = [a for p in profiles for a in ("--profile", p)]
    start = subprocess.run([*compose, *prof, "up", "-d", "--build", *services], check=False)
    if start.returncode != 0:
        return start.returncode
    deadline = time.monotonic() + timeout_s
    last = ""
    while True:
        ps = run([*compose, *prof, "ps", "-a", "--format", "json", *services])
        ready, waiting, failed = evaluate(parse_ps(ps.stdout))
        if failed:
            print(f"stack: FAILED {failed}", file=sys.stderr)
            return 1
        if ready:
            print("stack: all services ready")
            subprocess.run([*compose, *prof, "ps", "-a", *services], check=False)
            return 0
        msg = ", ".join(waiting)
        if msg != last:
            print(f"stack: waiting on {msg}")
            last = msg
        if time.monotonic() > deadline:
            print(f"stack: TIMEOUT after {timeout_s:.0f}s waiting on {msg}", file=sys.stderr)
            return 1
        time.sleep(3)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=["up"])
    parser.add_argument("services", nargs="*")
    parser.add_argument("--compose", default="docker compose")
    parser.add_argument("--profile", action="append", default=[])
    parser.add_argument("--timeout", type=float, default=300)
    args = parser.parse_args()
    sys.exit(up(shlex.split(args.compose), args.profile, args.services, args.timeout))


if __name__ == "__main__":
    main()
