"""Publish a new course registration or resend a saved one."""

import argparse
from uuid import uuid4

import pika

from common import SERVICES, Registration, connect, database, declare_exchange, subscribe


def init_queues(shared):
    services = ("shared",) if shared else SERVICES
    with connect() as connection:
        channel = connection.channel()
        queues = [subscribe(channel, service, shared) for service in services]
    print("Queues ready | " + ", ".join(queues))


def prepare_event(args):
    with database("registrations", args.shared) as db:
        db.execute("""
            CREATE TABLE IF NOT EXISTS registrations (
                event_id TEXT PRIMARY KEY,
                body BLOB NOT NULL
            )
        """)
        if args.command == "resend":
            row = db.execute(
                "SELECT body FROM registrations WHERE event_id = ?", (args.event_id,)
            ).fetchone()
            if row is None:
                raise ValueError(f"Unknown event ID {args.event_id}.")
            return Registration.decode(row[0])

        event = Registration(uuid4().hex, args.student_id, args.course_id, args.credits)
        # Commit before publishing so a failed send can be retried with the same ID.
        with db:
            db.execute(
                "INSERT INTO registrations (event_id, body) VALUES (?, ?)",
                (event.event_id, event.encode()),
            )
        return event


def publish(event, shared):
    with connect() as connection:
        channel = connection.channel()
        exchange = declare_exchange(channel, shared)
        channel.confirm_delivery()
        send(channel, exchange, event)


def send(channel, exchange, event):
    channel.basic_publish(
        exchange=exchange,
        routing_key="",
        body=event.encode(),
        properties=pika.BasicProperties(
            content_type="application/json",
            delivery_mode=pika.DeliveryMode.Persistent,
            message_id=event.event_id,
        ),
        mandatory=True,
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--shared", action="store_true", help="use one shared queue")
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("init", help="create and bind queues before publishing")
    add = commands.add_parser("add", help="register a student for a course")
    add.add_argument("student_id")
    add.add_argument("course_id")
    add.add_argument("credits", type=int)
    resend = commands.add_parser("resend", help="publish a saved registration again")
    resend.add_argument("event_id")
    args = parser.parse_args()

    if args.command == "init":
        init_queues(args.shared)
        return

    try:
        event = prepare_event(args)
    except ValueError as error:
        parser.error(str(error))

    try:
        publish(event, args.shared)
    except pika.exceptions.AMQPError as error:
        mode = "--shared " if args.shared else ""
        parser.exit(
            1,
            f"Publish unconfirmed ({error}). Check RabbitMQ and queue bindings, then run "
            f"python register.py {mode}resend {event.event_id}\n",
        )
    action = "Sent" if args.command == "add" else "Resent"
    print(f"{action} {event.event_id} | {event.student_id} | {event.course_id} | {event.credits} credits")


if __name__ == "__main__":
    main()
