import os

import pika

RABBITMQ_HOST = os.getenv("RABBITMQ_HOST", "rabbitmq")
RABBITMQ_USER = os.getenv("RABBITMQ_USER", "mykyta")
RABBITMQ_PASS = os.getenv("RABBITMQ_PASS", "mykyta")

LIBRARY_EXCHANGE = "library.events"
LIBRARY_DLX = "library.events.dlx"
LIBRARY_DLQ = "library.events.dlq"
ANALYTICS_QUEUE = "analytics.library-events"
ANALYTICS_EXCHANGE = "analytics.events"
SAGA_REPLY_QUEUE = "library.saga-replies"
SAGA_REPLY_KEY = "saga.reply"

DELIVERY_LIMIT = int(os.getenv("CONSUMER_DELIVERY_LIMIT", "3"))


def connection_parameters(heartbeat: int = 60) -> pika.ConnectionParameters:
    return pika.ConnectionParameters(
        host=RABBITMQ_HOST,
        port=5672,
        credentials=pika.PlainCredentials(RABBITMQ_USER, RABBITMQ_PASS),
        heartbeat=heartbeat,
        blocked_connection_timeout=30,
        connection_attempts=1,
        socket_timeout=5,
    )


def declare_topology(channel) -> None:
    channel.exchange_declare(LIBRARY_EXCHANGE, exchange_type="topic", durable=True)
    channel.exchange_declare(LIBRARY_DLX, exchange_type="fanout", durable=True)
    channel.exchange_declare(ANALYTICS_EXCHANGE, exchange_type="topic", durable=True)

    channel.queue_declare(LIBRARY_DLQ, durable=True)
    channel.queue_bind(LIBRARY_DLQ, LIBRARY_DLX)

    channel.queue_declare(
        ANALYTICS_QUEUE,
        durable=True,
        arguments={
            "x-queue-type": "quorum",
            "x-delivery-limit": DELIVERY_LIMIT,
            "x-dead-letter-exchange": LIBRARY_DLX,
        },
    )
    channel.queue_bind(ANALYTICS_QUEUE, LIBRARY_EXCHANGE, routing_key="library.#")

    channel.queue_declare(SAGA_REPLY_QUEUE, durable=True)
    channel.queue_bind(SAGA_REPLY_QUEUE, ANALYTICS_EXCHANGE, routing_key=SAGA_REPLY_KEY)


def dead_letter_reason(properties) -> tuple[str, str | None]:
    headers = properties.headers or {}
    deaths = headers.get("x-death") or []
    if deaths:
        first = deaths[0]
        return str(first.get("reason")), first.get("queue")
    return str(headers.get("x-first-death-reason", "unknown")), headers.get("x-first-death-queue")
