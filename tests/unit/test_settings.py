import pytest

from common.settings import DEFAULT_PRODUCTS, SettingsError, load_settings, parse_products

pytestmark = pytest.mark.unit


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


def test_dotenv_is_read_and_real_env_wins(tmp_path, monkeypatch) -> None:
    dotenv = tmp_path / ".env"
    dotenv.write_text(
        "# comment\n\nPOSTGRES_PORT=6000\nS3_ACCESS_KEY='quoted'\nPRODUCTS=ETH-USD\n",
        encoding="utf-8",
    )
    monkeypatch.setenv("PRODUCTS", "SOL-USD")
    s = load_settings(dotenv=dotenv)
    assert s.postgres_port == 6000
    assert s.s3_access_key == "quoted"
    assert s.products == ("SOL-USD",)


def test_missing_dotenv_falls_back_to_defaults(tmp_path) -> None:
    s = load_settings({})
    assert s.postgres_port == 5442
    assert "port=5442" in s.postgres_dsn
    assert load_settings(dotenv=tmp_path / "nope").lake_bucket == "lake"


def test_bad_integer_is_rejected() -> None:
    with pytest.raises(SettingsError, match="POSTGRES_PORT"):
        load_settings({"POSTGRES_PORT": "abc"})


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
