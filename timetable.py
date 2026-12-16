from common import run


def summarize(db, event):
    rows = db.execute(
        "SELECT DISTINCT course_id FROM registrations WHERE student_id = ? ORDER BY course_id",
        (event.student_id,),
    )
    courses = ", ".join(course for course, in rows)
    return f"{event.student_id} | Courses: {courses}"


if __name__ == "__main__":
    run("timetable", "Timetable", summarize, store=True)
