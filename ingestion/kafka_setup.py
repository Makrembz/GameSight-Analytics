"""
GameSight Analytics – Kafka Admin Utilities
=============================================
Creates topics, checks broker health, and provides a shared
KafkaProducer factory so every producer uses the same serialiser
settings.
"""

import json
import logging
from kafka import KafkaProducer, KafkaAdminClient
from kafka.admin import NewTopic
from kafka.errors import TopicAlreadyExistsError

from config.settings import KafkaConfig

logger = logging.getLogger("gamesight.kafka")


# ------------------------------------------------------------------
# Topic creation
# ------------------------------------------------------------------
def create_topics(
    num_partitions: int = 3,
    replication_factor: int = 1,
) -> None:
    """Idempotently create all GameSight Kafka topics."""
    admin = KafkaAdminClient(
        bootstrap_servers=KafkaConfig.BOOTSTRAP_SERVERS,
        client_id="gamesight-admin",
    )

    new_topics = [
        NewTopic(
            name=topic,
            num_partitions=num_partitions,
            replication_factor=replication_factor,
        )
        for topic in KafkaConfig.ALL_TOPICS
    ]

    for topic in new_topics:
        try:
            admin.create_topics([topic])
            logger.info("Created topic: %s", topic.name)
        except TopicAlreadyExistsError:
            logger.debug("Topic already exists: %s", topic.name)
        except Exception as exc:
            logger.error("Failed to create topic %s: %s", topic.name, exc)

    admin.close()


# ------------------------------------------------------------------
# Producer factory
# ------------------------------------------------------------------
def get_producer() -> KafkaProducer:
    """Return a KafkaProducer that serialises values to JSON bytes."""
    return KafkaProducer(
        bootstrap_servers=KafkaConfig.BOOTSTRAP_SERVERS,
        value_serializer=lambda v: json.dumps(v, default=str).encode("utf-8"),
        key_serializer=lambda k: k.encode("utf-8") if isinstance(k, str) else k,
        acks="all",
        retries=3,
        linger_ms=10,
        batch_size=16_384,
    )


# ------------------------------------------------------------------
# Health-check helper
# ------------------------------------------------------------------
def kafka_is_available() -> bool:
    """Quick liveness probe for the Kafka cluster."""
    try:
        admin = KafkaAdminClient(
            bootstrap_servers=KafkaConfig.BOOTSTRAP_SERVERS,
            client_id="gamesight-healthcheck",
            request_timeout_ms=5000,
        )
        admin.close()
        return True
    except Exception:
        return False


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    if kafka_is_available():
        logger.info("Kafka broker is reachable — creating topics …")
        create_topics()
    else:
        logger.error("Cannot reach Kafka at %s", KafkaConfig.BOOTSTRAP_SERVERS)
