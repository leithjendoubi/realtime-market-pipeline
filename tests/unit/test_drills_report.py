import pytest

from scripts.drills import report

pytestmark = pytest.mark.unit

PASSED = """# Drill T3: inject malformed messages
started 2026-12-12T20:00:00Z

== before  [2026-12-12T20:00:01Z]
PASS 8 new DLQ messages
PASS every DLQ message has an error_reason header

finished 2026-12-12T20:01:00Z
RESULT T3 PASS 2/2
"""

FAILED = """# Drill T1: kill the candles job mid-batch, restart it
started 2026-12-12T21:00:00Z
PASS killed while a Spark job (micro-batch) was running
FAIL 0 duplicate | candles
RESULT T1 FAIL 1/2
"""

INTERRUPTED = """# Drill T5: restart the Kafka broker
started 2026-12-12T22:00:00Z
PASS kafka back and healthy
"""


def test_parse_passed():
    run = report.parse("T3", PASSED)
    assert run.title == "inject malformed messages"
    assert run.started == "2026-12-12T20:00:00Z"
    assert run.checks == [
        (True, "8 new DLQ messages"),
        (True, "every DLQ message has an error_reason header"),
    ]
    assert (run.result, run.score) == ("PASS", "2/2")


def test_parse_interrupted_has_no_result():
    run = report.parse("T5", INTERRUPTED)
    assert run.result is None
    assert run.checks == [(True, "kafka back and healthy")]


def test_build_table(tmp_path):
    (tmp_path / "T3.txt").write_text(PASSED, encoding="utf-8")
    (tmp_path / "T1.txt").write_text(FAILED, encoding="utf-8")
    (tmp_path / "T5.txt").write_text(INTERRUPTED, encoding="utf-8")
    md = report.build(tmp_path)
    rows = {ln.split(" | ")[0].lstrip("| "): ln for ln in md.splitlines() if ln.startswith("| T")}
    assert set(rows) == set(report.ORDER)
    assert "✅ 8 new DLQ messages" in rows["T3"]
    assert "**PASS** 2/2" in rows["T3"]
    assert "[T3.txt](drills/T3.txt)" in rows["T3"]
    assert "❌ 0 duplicate \\| candles" in rows["T1"]  # pipe escaped inside a table cell
    assert "**FAIL** 1/2" in rows["T1"]
    assert "interrupted" in rows["T5"]
    for name in ("T2", "T4", "T6"):
        assert "not run yet" in rows[name]
    assert "T4" in md.split("## Run order", 1)[1]


def test_run_all_order():
    from scripts.drills import run_all

    assert run_all.ORDER == ("T6", "T7", "T1", "T2", "T3", "T5", "T8", "T9", "T10", "T4")
    assert set(run_all.ORDER) == set(report.ORDER)
    assert len(run_all.ORDER) == 10


def test_parse_two_digit_drill():
    run = report.parse("T10", "# Drill T10: bad sales\nPASS a\nRESULT T10 PASS 1/1\n")
    assert (run.title, run.result, run.score) == ("bad sales", "PASS", "1/1")
