from common import run


def send(event):
    return f"Email sent to student {event.student_id} for {event.course_id}"


if __name__ == "__main__":
    run("email", "Email", send)
