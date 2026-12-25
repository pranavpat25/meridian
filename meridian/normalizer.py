"""Worker: raw.events -> canonical.events, or quarantine.events on failure.

Run: python -m meridian.normalizer

Offsets are committed only after the results are confirmed, so a crash can
repeat messages but never lose them. Any problem with a payload sends it to
quarantine; any problem with the stream stops the worker, and Docker restarts it.
"""

import logging
import os
import signal
from dataclasses import dataclass
from datetime import datetime

from confluent_kafka import Consumer, KafkaException, Message, TopicPartition
from confluent_kafka.admin import AdminClient
from dotenv import load_dotenv
from pydantic import ValidationError

from meridian import voltra_adapter
from meridian.stream import (
    OutgoingMessage,
    Publisher,
    create_producer,
    ensure_topic,
)

BATCH_SIZE = 500
# A reason can quote the payload; keep it from making the message too large.
MAX_REASON_CHARS = 500
ADAPTERS = {"voltra": voltra_adapter.to_canonical}

logger = logging.getLogger("normalizer")


@dataclass(frozen=True)
class Topics:
    raw: str
    canonical: str
    quarantine: str


def describe(error: Exception) -> str:
    if isinstance(error, ValidationError):
        text = "; ".join(
            f"{'.'.join(map(str, e['loc'])) or 'event'}: {e['msg']}"
            for e in error.errors()
        )
    else:
        text = str(error)
    return f"{type(error).__name__}: {text}"[:MAX_REASON_CHARS]


def convert(message: Message, topics: Topics) -> OutgoingMessage:
    """Return the message to publish. Never raises because of a bad payload."""
    try:
        headers = dict(message.headers() or [])
        oem = headers["oem"].decode()
        received_at = datetime.fromisoformat(headers["received_at"].decode())
        if oem not in ADAPTERS:
            raise LookupError(f"no mapping for OEM {oem!r}")
        event = ADAPTERS[oem](message.value(), received_at)
        return OutgoingMessage(
            topics.canonical,
            event.model_dump_json().encode(),
            headers=[],
            key=event.vehicle_id,
        )
    except Exception as error:  # deliberate: one bad message must not stop us
        reason = describe(error)
        logger.warning(
            "quarantined %s[%s]@%s: %s",
            message.topic(),
            message.partition(),
            message.offset(),
            reason,
        )
        return OutgoingMessage(
            topics.quarantine,
            message.value(),
            headers=[
                *(message.headers() or []),
                ("reason", reason.encode(errors="replace")),
                ("raw_topic", message.topic()),
                ("raw_partition", str(message.partition())),
                ("raw_offset", str(message.offset())),
            ],
        )


def process_batch(
    consumer: Consumer, publisher: Publisher, messages: list[Message], topics: Topics
) -> None:
    for message in messages:
        if message.error():
            raise KafkaException(message.error())

    # If this raises, nothing is committed and the batch is read again.
    publisher.publish([convert(message, topics) for message in messages])

    # The committed offset is the next one to read, hence + 1.
    next_offsets = {m.partition(): m.offset() + 1 for m in messages}
    consumer.commit(
        offsets=[TopicPartition(topics.raw, p, o) for p, o in next_offsets.items()],
        asynchronous=False,
    )


def create_consumer(servers: str, group: str) -> Consumer:
    return Consumer(
        {
            "bootstrap.servers": servers,
            "group.id": group,
            "enable.auto.commit": False,
            "auto.offset.reset": "earliest",
        }
    )


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
    load_dotenv()
    servers = os.environ["KAFKA_BOOTSTRAP_SERVERS"]
    topics = Topics(
        raw=os.environ.get("RAW_TOPIC", "raw.events"),
        canonical=os.environ.get("CANONICAL_TOPIC", "canonical.events"),
        quarantine=os.environ.get("QUARANTINE_TOPIC", "quarantine.events"),
    )
    admin = AdminClient({"bootstrap.servers": servers})
    ensure_topic(admin, topics.raw, keep_forever=True)
    ensure_topic(admin, topics.quarantine, keep_forever=True)
    # Canonical events can be rebuilt from raw, so default retention is fine.
    ensure_topic(admin, topics.canonical, keep_forever=False)

    stopping = False

    def stop(signum, frame):
        nonlocal stopping
        stopping = True

    signal.signal(signal.SIGTERM, stop)  # sent by "docker compose stop"
    signal.signal(signal.SIGINT, stop)

    publisher = Publisher(create_producer(servers))
    consumer = create_consumer(servers, group="normalizer")
    consumer.subscribe([topics.raw])
    logger.info("reading %s", topics.raw)
    try:
        while not stopping:
            messages = consumer.consume(BATCH_SIZE, timeout=1)
            if messages:
                process_batch(consumer, publisher, messages, topics)
                logger.info("processed %d messages", len(messages))
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
