from decimal import Decimal

import pytest

from common.settings import DEFAULT_PRODUCTS, SettingsError, load_settings, parse_products

pytestmark = pytest.mark.unit


@pytest.fixture
def clean_env(monkeypatch):
    """Tests that read the real environment must not see the container's/CI's variables."""
    import os

    for key in list(os.environ):
        if key.isupper() and key not in {"PATH", "HOME", "TEMP", "TMP", "SYSTEMROOT"}:
            monkeypatch.delenv(key, raising=False)
    return monkeypatch


def test_defaults_match_spec_topics_and_pairs() -> None:
    s = load_settings({})
    assert s.products == DEFAULT_PRODUCTS
    assert s.kafka_bootstrap_servers == "localhost:29092"
    assert (s.topic_trades, s.topic_dlq, s.topic_alerts) == (
        "market.trades.v1",
        "market.trades.dlq",
        "market.alerts.v1",
    )


def test_env_overrides_defaults() -> None:
    s = load_settings({"PRODUCTS": "BTC-USD", "KAFKA_BOOTSTRAP_SERVERS": "kafka:9092"})
    assert s.products == ("BTC-USD",)
    assert s.kafka_bootstrap_servers == "kafka:9092"


def test_dotenv_is_read_and_real_env_wins(tmp_path, clean_env) -> None:
    dotenv = tmp_path / ".env"
    dotenv.write_text(
        "# comment\n\nPOSTGRES_PORT=6000\nS3_ACCESS_KEY='quoted'\nPRODUCTS=ETH-USD\n",
        encoding="utf-8",
    )
    clean_env.setenv("PRODUCTS", "SOL-USD")
    s = load_settings(dotenv=dotenv)
    assert s.postgres_port == 6000
    assert s.s3_access_key == "quoted"
    assert s.products == ("SOL-USD",)


def test_missing_dotenv_falls_back_to_defaults(tmp_path, clean_env) -> None:
    s = load_settings({})
    assert s.postgres_port == 5442
    assert "port=5442" in s.postgres_dsn
    assert load_settings(dotenv=tmp_path / "nope").lake_bucket == "lake"


def test_dotenv_is_ignored_inside_containers(tmp_path, clean_env) -> None:
    dotenv = tmp_path / ".env"
    dotenv.write_text("POSTGRES_PORT=6000\n", encoding="utf-8")
    clean_env.setenv("RMP_IN_CONTAINER", "1")
    assert load_settings(dotenv=dotenv).postgres_port == 5442


def test_bad_integer_is_rejected() -> None:
    with pytest.raises(SettingsError, match="POSTGRES_PORT"):
        load_settings({"POSTGRES_PORT": "abc"})


def test_sale_check_defaults() -> None:
    s = load_settings({})
    assert (s.topic_sales, s.topic_sales_dlq, s.topic_price_alerts, s.topic_feed_gaps) == (
        "treasury.sales.v1",
        "treasury.sales.dlq",
        "treasury.price_alerts.v1",
        "market.feed_gaps.v1",
    )
    assert s.sale_loss_limit_bps == Decimal("25")
    assert (s.sale_min_trades, s.sales_interval_s, s.sales_bad_rate) == (5, 10.0, 0.05)
    assert s.sales_seed is None
    assert (s.sales_metrics_port, s.checker_metrics_port) == (8001, 8002)


def test_sale_check_overrides() -> None:
    s = load_settings(
        {
            "TOPIC_SALES": "a",
            "TOPIC_SALES_DLQ": "b",
            "TOPIC_PRICE_ALERTS": "c",
            "TOPIC_FEED_GAPS": "d",
            "SALE_LOSS_LIMIT_BPS": "12.5",
            "SALE_MIN_TRADES": "3",
            "SALES_INTERVAL_S": "2",
            "SALES_BAD_RATE": "0",
            "SALES_SEED": "0",
            "SALES_METRICS_PORT": "9001",
            "CHECKER_METRICS_PORT": "9002",
        }
    )
    assert (s.topic_sales, s.topic_sales_dlq, s.topic_price_alerts, s.topic_feed_gaps) == tuple(
        "abcd"
    )
    assert s.sale_loss_limit_bps == Decimal("12.5")
    assert isinstance(s.sale_loss_limit_bps, Decimal)
    assert (s.sale_min_trades, s.sales_interval_s, s.sales_bad_rate) == (3, 2.0, 0.0)
    assert s.sales_seed == 0  # 0 is a seed, not "unset"
    assert (s.sales_metrics_port, s.checker_metrics_port) == (9001, 9002)


@pytest.mark.parametrize(
    ("name", "raw"),
    [
        ("SALE_LOSS_LIMIT_BPS", "abc"),
        ("SALE_LOSS_LIMIT_BPS", "NaN"),
        ("SALES_BAD_RATE", "1.5"),
        ("SALES_SEED", "x"),
    ],
)
def test_bad_sale_settings_are_rejected(name: str, raw: str) -> None:
    with pytest.raises(SettingsError, match=name):
        load_settings({name: raw})


def test_parse_products_strips_whitespace_and_empty_items() -> None:
    assert parse_products(" BTC-USD , ETH-USD,,SOL-USD ") == ("BTC-USD", "ETH-USD", "SOL-USD")


@pytest.mark.parametrize(
    ("raw", "message"),
    [
        ("", "empty"),
        (" , ", "empty"),
        ("btc-usd", "invalid"),
        ("BTCUSD", "invalid"),
        ("BTC-USD,ETH-USD,BTC-USD", "duplicates"),
    ],
)
def test_parse_products_rejects_bad_lists(raw: str, message: str) -> None:
    with pytest.raises(SettingsError, match=message):
        parse_products(raw)
