"""Run all five RabbitMQ exercises or select one by question number."""

import argparse
import hashlib
import os
import re
import subprocess
import sys
import tempfile
from collections import Counter
from pathlib import Path
from time import monotonic, sleep
from uuid import uuid4

import pika

from common import SERVICES, Registration, connect
from register import send
from tuition import PRICE_PER_CREDIT


EVENT_ID = re.compile(r"\b[0-9a-f]{32}\b")
ROOT = Path(__file__).resolve().parent


class Demo:
    def __init__(self, connection, state, number):
        self.connection = connection
        self.prefix = f"demo{number}-{uuid4().hex[:8]}"
        self.env = dict(
            os.environ,
            COURSE_NAMESPACE=self.prefix,
            COURSE_STATE_DIR=state,
            PYTHONIOENCODING="utf-8",
        )
        self.processes = []
        self.state = Path(state)
        self.mode = ()

    def launch(self, service, *args, stdout=subprocess.PIPE):
        script = "email_worker.py" if service == "email" else f"{service}.py"
        command = [script, *self.mode, *args]
        print("$ python " + " ".join(command), flush=True)
        process = subprocess.Popen(
            [sys.executable, "-u", *command],
            stdout=stdout,
            stderr=subprocess.STDOUT,
            encoding="utf-8",
            cwd=ROOT,
            env=self.env,
        )
        self.processes.append(process)
        return process

    def output(self, process, *, stopped=False, show=True):
        out, _ = process.communicate(timeout=20)
        if show or process.returncode:
            print(out, end="", flush=True)
        if process.returncode and not stopped:
            raise RuntimeError(f"{process.args[2]} exited with code {process.returncode}.")
        return out

    def register(self, *args):
        return self.output(self.launch("register", *args))

    def init(self, *, shared=False):
        self.mode = ("--shared",) if shared else ()
        self.register("init")
        flow = "shared" if shared else "registered"
        self.exchange = f"{self.prefix}.{flow}"

    def add(self, student, course, credits):
        result = self.register("add", student, course, str(credits))
        return EVENT_ID.search(result).group()

    def publish_batch(self, events):
        with self.connection.channel() as channel:
            channel.confirm_delivery()
            for event in events:
                send(channel, self.exchange, event)
        print(f"Publisher | {len(events)} confirmed | {len({e.event_id for e in events})} unique IDs")

    def start(self, service, limit=1):
        return self.launch(service, "--limit", str(limit))

    def queue(self, service):
        # A passive check on a missing queue closes only this temporary channel.
        with self.connection.channel() as channel:
            name = f"{self.prefix}.{service}"
            return channel.queue_declare(queue=name, passive=True).method

    def wait_for(self, service, consumers=1):
        deadline = monotonic() + 15
        while monotonic() < deadline:
            try:
                if self.queue(service).consumer_count == consumers:
                    return
            except pika.exceptions.ChannelClosedByBroker as error:
                if error.reply_code != 404:
                    raise
            sleep(0.05)
        raise RuntimeError(f"Timed out waiting for {consumers} consumers on {service}.")

    def close(self):
        for worker in self.processes:
            if worker.poll() is None:
                worker.terminate()
                worker.communicate(timeout=10)

        # Only delete queues and exchanges created in this demo's namespace.
        with self.connection.channel() as channel:
            for service in (*SERVICES, "stats", "shared"):
                channel.queue_delete(queue=f"{self.prefix}.{service}")
            for flow in ("registered", "shared"):
                channel.exchange_delete(exchange=f"{self.prefix}.{flow}")


def fanout(demo):
    demo.init()
    workers = [demo.start(service) for service in SERVICES]
    for service in SERVICES:
        demo.wait_for(service)
    event_id = demo.add("SV01", "CSDL", 3)
    for worker in workers:
        output = demo.output(worker)
        assert EVENT_ID.findall(output) == [event_id]
    print("All three consumers received the same event ID.")


def competing_consumers(demo):
    demo.init(shared=True)
    workers = [demo.start(service) for service in SERVICES]
    demo.wait_for("shared", 3)
    events = [demo.add("SV02", course, 3) for course in ("CSDL", "MMT", "HDH")]
    results = "".join(demo.output(worker) for worker in workers)
    assert Counter(EVENT_ID.findall(results)) == Counter(events)
    assert demo.queue("shared").message_count == 0
    print("Each of the three event IDs appeared at one consumer.")


def stop_tuition(demo):
    worker = demo.launch("tuition")
    demo.wait_for("tuition")
    worker.terminate()
    demo.output(worker, stopped=True)
    demo.wait_for("tuition", 0)
    print("Tuition stopped.")


def offline(demo):
    demo.init()
    stop_tuition(demo)
    courses = {"CSDL": 3, "MMT": 3, "HDH": 2, "CTDL": 3, "WEB": 2}
    events = [demo.add("SV03", course, credits) for course, credits in courses.items()]
    queue = demo.queue("tuition")
    print(f"RabbitMQ | {queue.consumer_count} consumers | {queue.message_count} messages waiting")
    assert queue.consumer_count == 0 and queue.message_count == len(events)

    output = demo.output(demo.start("tuition", len(events)))
    assert Counter(EVENT_ID.findall(output)) == Counter(events)
    assert output.rstrip().endswith("13 credits | Total 6,500,000 VND")
    waiting = demo.queue("tuition").message_count
    assert waiting == 0
    print(f"RabbitMQ | {waiting} messages waiting after Tuition restarted.")


def new_subscriber(demo):
    source = ROOT / "register.py"
    before = hashlib.sha256(source.read_bytes()).hexdigest()
    print(f"register.py before Statistics | SHA-256 {before[:16]}")
    demo.init()
    worker = demo.start("stats", 2)
    demo.wait_for("stats")
    demo.add("SV04", "CSDL", 3)
    demo.add("SV05", "CSDL", 3)
    output = demo.output(worker)
    assert re.findall(r"CSDL \| Enrollment: (\d+)", output) == ["1", "2"]
    after = hashlib.sha256(source.read_bytes()).hexdigest()
    print(f"register.py after Statistics  | SHA-256 {after[:16]}")
    assert before == after


def duplicate(demo):
    demo.init()
    event_id = demo.add("SV06", "CSDL", 3)
    first = demo.output(demo.start("tuition"))
    demo.register("resend", event_id)
    second = demo.output(demo.start("tuition"))
    assert "Duplicate skipped" not in first and "Duplicate skipped" in second
    for output in (first, second):
        assert event_id in output
        assert output.rstrip().endswith("3 credits | Total 1,500,000 VND")
    print("Two deliveries resulted in one tuition charge.")


def measure_distribution(demo, events, shared):
    demo.init(shared=shared)
    workers = {}
    # Files let all workers log freely even when a pipe would fill up.
    for service in SERVICES:
        log = demo.state / f"{demo.prefix}-{service}.log"
        with log.open("wb") as stream:
            workers[service] = (demo.launch(service, stdout=stream), log)
    if shared:
        demo.wait_for("shared", len(SERVICES))
    else:
        for service in SERVICES:
            demo.wait_for(service)
    demo.publish_batch(events)

    expected = Counter(event.event_id for event in events)
    target = len(events) if shared else len(events) * len(SERVICES)
    deadline = monotonic() + 30
    while monotonic() < deadline:
        deliveries = {}
        for service, (worker, log) in workers.items():
            if worker.poll() is not None:
                raise RuntimeError(log.read_text(encoding="utf-8"))
            deliveries[service] = Counter(EVENT_ID.findall(log.read_text(encoding="utf-8")))
        if sum(counts.total() for counts in deliveries.values()) >= target:
            break
        sleep(0.05)
    else:
        raise TimeoutError("Missing deliveries")

    # Close the consumers, then check for messages returned before ACK.
    for worker, _ in workers.values():
        worker.terminate()
        worker.wait(timeout=10)
    queues = ("shared",) if shared else SERVICES
    for queue in queues:
        demo.wait_for(queue, 0)
        assert demo.queue(queue).message_count == 0

    for service, counts in deliveries.items():
        print(f"{service:10} | {counts.total():3} deliveries | {len(counts):3} unique IDs")
        if not shared:
            assert counts == expected
    combined = sum(deliveries.values(), Counter())
    if shared:
        assert combined == expected
    print(f"Total      | {combined.total():3} deliveries | {len(combined):3} unique IDs")


def measure_enrollment(demo, events):
    demo.init()
    worker = demo.start("stats", len(events))
    demo.wait_for("stats")
    demo.publish_batch(events)
    output = demo.output(worker, show=False)
    counts = re.findall(r"CSDL \| Enrollment: (\d+)", output)
    assert list(map(int, counts)) == list(range(1, len(events) + 1))
    assert Counter(EVENT_ID.findall(output)) == Counter(e.event_id for e in events)
    print(f"CSDL | {len(events)} distinct students | {counts[-1]} counted")


def measure_tuition(demo, courses, copies):
    demo.init()
    if copies == 1:
        stop_tuition(demo)
    sent = courses * copies
    demo.publish_batch(sent)
    queue = demo.queue("tuition")
    print(f"Tuition | {queue.consumer_count} consumers | {queue.message_count} waiting")
    assert queue.consumer_count == 0 and queue.message_count == len(sent)
    start = monotonic()
    worker = demo.start("tuition", len(sent))
    output = demo.output(worker, show=False)
    elapsed = monotonic() - start
    received = EVENT_ID.findall(output)
    assert Counter(received) == Counter(event.event_id for event in sent)
    waiting = demo.queue("tuition").message_count
    assert waiting == 0
    skipped = output.count("Duplicate skipped")
    assert skipped == len(sent) - len(courses)
    print(f"Tuition | {len(received)} received | {skipped} duplicates skipped | {waiting} waiting")
    prices = {event.event_id: event.credits * PRICE_PER_CREDIT for event in courses}
    if copies == 1:
        print(f"Worker launch to exit | {elapsed:.3f} s")
    else:
        naive = sum(prices[event_id] for event_id in received)
        print(f"Calculated without deduplication | {naive:,} VND")
    assert output.rstrip().endswith(f"Total {sum(prices.values()):,} VND")
    print(output.splitlines()[-1])


def measure(demo, question):
    if question in (3, 5):
        courses = [
            Registration(uuid4().hex, "SV01", f"COURSE{i:03}", 3)
            for i in range(1, 101)
        ]
        measure_tuition(demo, courses, copies=3 if question == 5 else 1)
        return

    students = [
        Registration(uuid4().hex, f"SV{i:03}", "CSDL", 3)
        for i in range(1, 101)
    ]
    if question == 4:
        measure_enrollment(demo, students)
    else:
        measure_distribution(demo, students, shared=question == 2)


CASES = (fanout, competing_consumers, offline, new_subscriber, duplicate)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    numbers = range(1, len(CASES) + 1)
    parser.add_argument("question", nargs="?", type=int, choices=numbers)
    parser.add_argument("--measure", action="store_true", help="also measure 100 registrations")
    args = parser.parse_args()
    if not __debug__:
        parser.error("Run without -O so the scenario checks are enabled.")

    with tempfile.TemporaryDirectory(prefix="course-demo-") as state, connect() as connection:
        print(f"RabbitMQ connected | Python {sys.version.split()[0]} | Pika {pika.__version__}")
        questions = [args.question] if args.question else numbers
        for number in questions:
            print(f"=== Question {number} ===", flush=True)
            demo = Demo(connection, state, number)
            try:
                CASES[number - 1](demo)
            finally:
                demo.close()
            if args.measure:
                print("--- 100 registrations ---", flush=True)
                batch = Demo(connection, state, number)
                try:
                    measure(batch, number)
                finally:
                    batch.close()
            print("PASS", flush=True)


if __name__ == "__main__":
    main()
