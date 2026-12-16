"""RabbitMQ connections, registration messages and consumer processing."""

import argparse
import json
import os
import sqlite3
from contextlib import closing
from dataclasses import asdict, dataclass
from pathlib import Path
from uuid import UUID

import pika


SERVICES = ("email", "tuition", "timetable")
NAMESPACE = os.environ.get("COURSE_NAMESPACE", "course")
AMQP_URL = os.environ.get(
    "COURSE_AMQP_URL",
    f"amqp://guest:guest@127.0.0.1:{os.environ.get('COURSE_AMQP_PORT', '5672')}/%2F",
)


@dataclass(frozen=True)
class Registration:
    event_id: str
    student_id: str
    course_id: str
    credits: int

    def __post_init__(self):
        if not isinstance(self.event_id, str) or UUID(self.event_id).hex != self.event_id:
            raise ValueError("The event ID must be a hexadecimal UUID.")
        for code in (self.student_id, self.course_id):
            if not isinstance(code, str) or not code.strip() or not code.isprintable():
                raise ValueError("Student and course IDs must be nonempty printable strings.")
        if type(self.credits) is not int or not 1 <= self.credits <= 2**31 - 1:
            raise ValueError("Credits must be a positive 32-bit integer.")

    def encode(self):
        return json.dumps(asdict(self), ensure_ascii=False).encode("utf-8")

    @classmethod
    def decode(cls, body):
        return cls(**json.loads(body))


def connect():
    params = pika.URLParameters(AMQP_URL)
    params.blocked_connection_timeout = 30
    return pika.BlockingConnection(params)


def declare_exchange(channel, shared):
    flow = "shared" if shared else "registered"
    exchange = f"{NAMESPACE}.{flow}"
    channel.exchange_declare(exchange=exchange, exchange_type="fanout", durable=True)
    return exchange


def subscribe(channel, service, shared=False):
    exchange = declare_exchange(channel, shared)
    queue = f"{NAMESPACE}.shared" if shared else f"{NAMESPACE}.{service}"
    channel.queue_declare(queue=queue, durable=True)
    channel.queue_bind(queue=queue, exchange=exchange)
    return queue


def database(service, shared):
    mode = "shared" if shared else "fanout"
    directory = Path(os.environ.get("COURSE_STATE_DIR", ".state")) / NAMESPACE / mode
    directory.mkdir(parents=True, exist_ok=True)
    return closing(sqlite3.connect(directory / f"{service}.sqlite3"))


def record(db, event, summarize):
    # The stored row is both the receipt and the input to the report.
    with db:
        result = db.execute(
            """INSERT INTO registrations (event_id, student_id, course_id, credits)
               VALUES (:event_id, :student_id, :course_id, :credits)
               ON CONFLICT(event_id) DO NOTHING""",
            asdict(event),
        )
        summary = summarize(db, event)
    return f"Duplicate skipped | {summary}" if result.rowcount == 0 else summary


def consume(service, label, args, handle):
    with connect() as connection:
        channel = connection.channel()
        queue = subscribe(channel, service, args.shared)
        channel.basic_qos(prefetch_count=1)
        print(f"{label} | Listening on {queue}", flush=True)
        messages = channel.consume(queue, auto_ack=False)
        for count, (method, _, body) in enumerate(messages, start=1):
            try:
                event = Registration.decode(body)
            except (TypeError, ValueError) as error:
                print(f"{label} | Invalid message | {error}", flush=True)
                channel.basic_reject(method.delivery_tag, requeue=False)
            else:
                summary = handle(event)
                print(f"{label} | {event.event_id} | {event.course_id} | {summary}", flush=True)
                channel.basic_ack(method.delivery_tag)

            if count == args.limit:
                break


def run(service, label, handle, *, store=False):
    parser = argparse.ArgumentParser(description=label)
    parser.add_argument("--shared", action="store_true", help="read from the shared queue")
    parser.add_argument("--limit", type=int, help="stop after this many deliveries")
    args = parser.parse_args()
    if args.limit is not None and args.limit <= 0:
        parser.error("--limit must be positive.")

    try:
        if not store:
            consume(service, label, args, handle)
            return

        with database(service, args.shared) as db:
            db.execute("""
                CREATE TABLE IF NOT EXISTS registrations (
                    event_id TEXT PRIMARY KEY,
                    student_id TEXT NOT NULL,
                    course_id TEXT NOT NULL,
                    credits INTEGER NOT NULL
                )
            """)
            consume(service, label, args, lambda event: record(db, event, handle))
    except KeyboardInterrupt:
        pass
