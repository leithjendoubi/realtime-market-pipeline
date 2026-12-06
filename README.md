# realtime-market-pipeline

> 🚧 Work in progress (milestone **M0**: repository scaffolding). The full README with architecture,
> measured latency and failure-drill results lands in M7.

Live crypto trades → Kafka → Spark Structured Streaming → 1-minute candles, VWAP and anomaly alerts,
with replayable raw storage in Delta Lake and full pipeline monitoring in Grafana.

- Design: [docs/spec.md](docs/spec.md)

## Dev setup (so far)

Requirements: Python 3.12, [uv](https://docs.astral.sh/uv/), GNU make, Docker Desktop.

```bash
make install     # uv sync --locked
make lint
make test-unit
```
