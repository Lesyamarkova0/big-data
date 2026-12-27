import json
import logging

logger = logging.getLogger(__name__)


def check_kafka_message(message):
    value = message.value()
    if value:
        logger.info(
            f"[AwaitSensor] Сигнал из Kafka: "
            f"topic={message.topic()}, "
            f"partition={message.partition()}, "
            f"offset={message.offset()}"
        )
        return True
    return False


def process_consumed_batch(message):
    raw = message.value()
    if isinstance(raw, bytes):
        raw = raw.decode("utf-8", errors="replace")
    logger.info(
        f"[ConsumeBatch] partition={message.partition()} "
        f"offset={message.offset()} "
        f"preview={raw[:120]}"
    )