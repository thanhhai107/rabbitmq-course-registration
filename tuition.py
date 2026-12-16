from common import run


PRICE_PER_CREDIT = 500_000


def summarize(db, event):
    credits, = db.execute(
        "SELECT SUM(credits) FROM registrations WHERE student_id = ?",
        (event.student_id,),
    ).fetchone()
    total = credits * PRICE_PER_CREDIT
    return f"{event.student_id} | {credits} credits | Total {total:,} VND"


if __name__ == "__main__":
    run("tuition", "Tuition", summarize, store=True)
