"""
GameSight Analytics – Health Check & Monitoring
=================================================
Provides health-check endpoints and Prometheus metrics
for all system components.
"""

import logging
from datetime import datetime, timezone

from prometheus_client import Counter, Gauge, Histogram

logger = logging.getLogger("gamesight.monitoring")

# ── Prometheus metrics ───────────────────────────────────────────

EVENTS_INGESTED = Counter(
    "gamesight_events_ingested_total",
    "Total events ingested from data sources",
    ["source", "topic"],
)

EVENTS_PROCESSED = Counter(
    "gamesight_events_processed_total",
    "Total events processed by Spark",
    ["pipeline"],
)

INGESTION_LATENCY = Histogram(
    "gamesight_ingestion_latency_seconds",
    "Latency of data ingestion cycles",
    ["source"],
)

ACTIVE_STREAMS = Gauge(
    "gamesight_active_streaming_queries",
    "Number of active Spark Structured Streaming queries",
)

DELTA_TABLE_SIZE = Gauge(
    "gamesight_delta_table_rows",
    "Approximate row count per Delta table",
    ["layer", "table"],
)

ML_MODEL_SCORE = Gauge(
    "gamesight_ml_model_r2",
    "R² score of the latest ML model",
    ["model"],
)


# ── Health check ─────────────────────────────────────────────────

def check_system_health() -> dict:
    """Aggregate health status of all components."""
    from ingestion.kafka_setup import kafka_is_available

    components = {
        "kafka": kafka_is_available(),
        "timestamp": datetime.now(timezone.utc).isoformat(),
    }

    # Check Delta Lake directories exist
    from pathlib import Path
    from config.settings import DeltaLakeConfig
    for layer, path in [
        ("bronze", DeltaLakeConfig.BRONZE_PATH),
        ("silver", DeltaLakeConfig.SILVER_PATH),
        ("gold", DeltaLakeConfig.GOLD_PATH),
    ]:
        components[f"delta_{layer}"] = Path(path).exists()

    components["overall"] = all(
        v for k, v in components.items() if k != "timestamp"
    )
    return components


if __name__ == "__main__":
    import json
    print(json.dumps(check_system_health(), indent=2))
