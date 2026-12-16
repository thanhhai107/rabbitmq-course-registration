from common import run


def summarize(db, event):
    count, = db.execute(
        "SELECT COUNT(DISTINCT student_id) FROM registrations WHERE course_id = ?",
        (event.course_id,),
    ).fetchone()
    return f"Enrollment: {count}"


if __name__ == "__main__":
    run("stats", "Statistics", summarize, store=True)
