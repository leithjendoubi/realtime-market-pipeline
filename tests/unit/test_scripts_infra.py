import json

import pytest

from common.settings import load_settings
from scripts.check_stack import DAY_MS, expected_topics, parse_describe
from scripts.s3sig import signing_key
from scripts.stack import ServiceState, evaluate, parse_ps

pytestmark = pytest.mark.unit


# ---------------------------------------------------------------- scripts.stack
def _ps_line(service: str, state: str, health: str = "", exit_code: int = 0) -> str:
    return json.dumps({"Service": service, "State": state, "Health": health, "ExitCode": exit_code})


def test_parse_ps_accepts_ndjson_and_array() -> None:
    ndjson = "\n".join([_ps_line("kafka", "running", "healthy"), _ps_line("kafka-init", "exited")])
    array = "[" + ",".join([_ps_line("kafka", "running", "healthy")]) + "]"
    assert [s.service for s in parse_ps(ndjson)] == ["kafka", "kafka-init"]
    assert parse_ps(array) == [ServiceState("kafka", "running", "healthy", 0)]
    assert parse_ps("") == []


def test_one_shot_exited_zero_counts_as_ready() -> None:
    states = [
        ServiceState("kafka", "running", "healthy", 0),
        ServiceState("kafka-init", "exited", "", 0),
        ServiceState("seaweedfs-init", "exited", "", 0),
        ServiceState("producer", "running", "", 0),  # no healthcheck: running is enough
    ]
    assert evaluate(states) == (True, [], [])


def test_one_shot_failure_and_crashed_service_are_failures() -> None:
    ready, _, failed = evaluate(
        [ServiceState("kafka-init", "exited", "", 1), ServiceState("kafka", "exited", "", 137)]
    )
    assert not ready
    assert failed == ["kafka-init exited 1", "kafka exited 137"]


def test_starting_and_unhealthy_services_are_waited_on() -> None:
    ready, waiting, failed = evaluate(
        [
            ServiceState("kafka", "running", "starting", 0),
            ServiceState("grafana", "running", "unhealthy", 0),
        ]
    )
    assert (ready, failed) == (False, [])
    assert waiting == ["kafka running/starting", "grafana unhealthy"]


def test_empty_ps_is_not_ready() -> None:
    assert evaluate([])[0] is False


# ---------------------------------------------------------------- scripts.s3sig
def test_sigv4_signing_key_matches_aws_documented_example() -> None:
    # AWS General Reference, "Examples of how to derive a signing key for Signature Version 4".
    key = signing_key("wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY", "20120215", "us-east-1", "iam")
    assert key.hex() == "f4780e2d9f65fa895f9c67b32ce1baf0b0d8a43505a000a1a9e090d414db404d"


# ---------------------------------------------------------------- scripts.check_stack
DESCRIBE = """\
Topic: market.trades.dlq\tTopicId: abc\tPartitionCount: 1\tReplicationFactor: 1\tConfigs: min.insync.replicas=1,retention.ms=1209600000
\tTopic: market.trades.dlq\tPartition: 0\tLeader: 1\tReplicas: 1\tIsr: 1
Topic: market.trades.v1\tTopicId: def\tPartitionCount: 3\tReplicationFactor: 1\tConfigs: retention.ms=604800000
Topic: other\tTopicId: ghi\tPartitionCount: 2\tReplicationFactor: 1\tConfigs:
"""  # noqa: E501


def test_parse_describe_reads_partitions_and_retention() -> None:
    assert parse_describe(DESCRIBE) == {
        "market.trades.dlq": (1, 14 * DAY_MS),
        "market.trades.v1": (3, 7 * DAY_MS),
        "other": (2, None),
    }


def test_expected_topics_follow_spec() -> None:
    assert expected_topics(load_settings({})) == {
        "market.trades.v1": (3, 604_800_000),
        "market.trades.dlq": (1, 1_209_600_000),
        "market.alerts.v1": (1, 604_800_000),
        "treasury.sales.v1": (1, 604_800_000),
        "treasury.sales.dlq": (1, 1_209_600_000),
        "treasury.price_alerts.v1": (1, 604_800_000),
        "market.feed_gaps.v1": (1, 604_800_000),
    }
