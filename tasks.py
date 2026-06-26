"""Celery tasks — replaces APScheduler."""

import logging
from celery import Celery
from celery.schedules import crontab
from celery_once import QueueOnce
from config import REDIS_URL, MSK_OFFSET, utcnow

log = logging.getLogger("tasks")

app = Celery("monitorcam", broker=REDIS_URL, backend=REDIS_URL)
app.conf.broker_connection_retry_on_startup = True
app.conf.timezone = "Europe/Moscow"
app.conf.ONCE = {
    "backend": "celery_once.backends.Redis",
    "settings": {"url": REDIS_URL, "default_timeout": 60 * 60},
}
app.conf.beat_schedule = {
    "poll-nvr": {
        "task": "tasks.poll_nvr_task",
        "schedule": 60.0,
    },
    "check-branches": {
        "task": "tasks.check_branches_task",
        "schedule": 120.0,
    },
    "auto-trim": {
        "task": "tasks.auto_trim_task",
        "schedule": crontab(minute=5),
    },
    "scheduled-report": {
        "task": "tasks.send_scheduled_report_task",
        "schedule": crontab(minute=10),
    },
}


@app.task(name="tasks.poll_nvr_task", base=QueueOnce, once={"graceful": True})
def poll_nvr_task():
    from nvr_poller import poll_nvr
    import cache
    poll_nvr()
    cache.delete("dashboard_data")


@app.task(name="tasks.check_branches_task", base=QueueOnce, once={"graceful": True})
def check_branches_task():
    from branch_poller import check_branches
    import cache
    check_branches()
    cache.delete("dashboard_data")


@app.task(name="tasks.auto_trim_task")
def auto_trim_task():
    from datetime import timedelta, datetime
    from sqlalchemy import text
    from database import SessionLocal, get_config, set_config

    # Check whether it's the configured run-hour (Moscow = UTC+3)
    try:
        run_hour = int(get_config("autotrim_hour", "3"))
    except ValueError:
        run_hour = 3
    now_utc = utcnow()
    now_msk = now_utc + MSK_OFFSET
    if now_msk.hour != run_hour:
        return  # not the right hour

    # Avoid double-run on the same calendar day (MSK)
    last_run_str = get_config("autotrim_last_run", "")
    if last_run_str:
        try:
            last_run = datetime.fromisoformat(last_run_str)
            if (now_utc - last_run).total_seconds() < 23 * 3600:
                return
        except ValueError:
            pass

    results: dict[str, int] = {}
    try:
        with SessionLocal() as db:
            if get_config("autotrim_pings_enabled", "0") == "1":
                days   = int(get_config("autotrim_pings_days", "30"))
                cutoff = now_utc - timedelta(days=days)
                r = db.execute(
                    text("DELETE FROM router_ping_log WHERE checked_at < :c"),
                    {"c": cutoff},
                )
                results["pings"] = r.rowcount

            if get_config("autotrim_events_enabled", "0") == "1":
                days   = int(get_config("autotrim_events_days", "365"))
                cutoff = now_utc - timedelta(days=days)
                r = db.execute(
                    text("DELETE FROM events WHERE event_time < :c"),
                    {"c": cutoff},
                )
                results["events"] = r.rowcount

            db.commit()
    except Exception:
        log.exception("auto_trim_task failed")
        raise
    result_str = ", ".join(f"{k}: {v}" for k, v in results.items()) or "ничего не удалено"
    set_config("autotrim_last_run", now_utc.isoformat(timespec="seconds"))
    set_config("autotrim_last_result", result_str)
    log.info("Auto-trim complete: %s", result_str)


@app.task(name="tasks.send_scheduled_report_task")
def send_scheduled_report_task():
    from datetime import timedelta, datetime
    from database import get_config, set_config

    if get_config("notify_schedule_enabled", "0") != "1":
        return

    try:
        times_per_day = int(get_config("notify_schedule_times_per_day", "1"))
        start_hour    = int(get_config("notify_schedule_start_hour",    "8"))
    except ValueError:
        times_per_day, start_hour = 1, 8
    # Only divisors of 24 produce exact equal intervals; fall back to 1.
    if times_per_day not in (1, 2, 3, 4, 6, 8, 12):
        times_per_day = 1

    interval = 24 // times_per_day
    scheduled_hours = [(start_hour + i * interval) % 24 for i in range(times_per_day)]

    now_utc = utcnow()
    now_msk = now_utc + MSK_OFFSET
    if now_msk.hour not in scheduled_hours:
        return

    # Avoid double-send within 90% of interval
    last_str = get_config("notify_last_sent", "")
    min_gap  = (24 / times_per_day) * 0.9 * 3600
    if last_str:
        try:
            if (now_utc - datetime.fromisoformat(last_str)).total_seconds() < min_gap:
                return
        except ValueError:
            pass

    title = f"Отчёт {now_msk.strftime('%d.%m.%Y %H:%M')}"
    from notifier import send_report
    results = send_report(title)
    if results and all(ok for ok, _ in results.values()):
        set_config("notify_last_sent", now_utc.isoformat(timespec="seconds"))
    log.info("Scheduled report: %s", results)
