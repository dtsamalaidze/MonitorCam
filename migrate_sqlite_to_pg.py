"""
One-shot migration: SQLite → PostgreSQL
Usage: docker compose exec app python migrate_sqlite_to_pg.py
"""
import sqlite3
from datetime import datetime
from sqlalchemy import text

SQLITE_PATH = "/app/data/monitor.db"

from database import SessionLocal, init_db, Branch, NVRDevice, Router, Camera, Event


def _dt(val):
    if val is None:
        return None
    if isinstance(val, datetime):
        return val
    try:
        return datetime.fromisoformat(str(val))
    except Exception:
        return None


def _bool(val):
    return bool(val) if val is not None else None


def migrate():
    conn = sqlite3.connect(SQLITE_PATH)
    conn.row_factory = sqlite3.Row
    cur = conn.cursor()

    print("Initializing PostgreSQL schema...")
    init_db()

    db = SessionLocal()
    try:
        print("Migrating branches...")
        cur.execute("SELECT * FROM branches")
        for row in cur.fetchall():
            db.merge(Branch(
                id=row["id"], name=row["name"], address=row["address"],
                created_at=_dt(row["created_at"]),
            ))
        db.flush()
        print(f"  done")

        print("Migrating NVR devices...")
        cur.execute("SELECT * FROM nvr_devices")
        cols = [d[0] for d in cur.description]
        for row in cur.fetchall():
            db.merge(NVRDevice(
                id=row["id"], name=row["name"], host=row["host"],
                port=row["port"],
                rtsp_port=row["rtsp_port"] if "rtsp_port" in cols else 554,
                user=row["user"], password=row["password"], model=row["model"],
                serial_number=row["serial_number"], enabled=_bool(row["enabled"]),
                last_seen=_dt(row["last_seen"]),
            ))
        db.flush()
        print(f"  done")

        print("Migrating routers...")
        cur.execute("SELECT * FROM routers")
        for row in cur.fetchall():
            db.merge(Router(
                id=row["id"], branch_id=row["branch_id"], ip=row["ip"],
                description=row["description"], is_online=_bool(row["is_online"]),
                response_ms=row["response_ms"], last_check=_dt(row["last_check"]),
            ))
        db.flush()
        print(f"  done")

        print("Migrating cameras...")
        cur.execute("SELECT * FROM cameras")
        for row in cur.fetchall():
            db.merge(Camera(
                id=row["id"], nvr_id=row["nvr_id"], branch_id=row["branch_id"],
                channel_id=row["channel_id"], name=row["name"],
                router_ip=row["router_ip"], is_online=_bool(row["is_online"]),
                detect_result=row["detect_result"], excluded=_bool(row["excluded"]),
                last_event_time=_dt(row["last_event_time"]),
                last_event_type=row["last_event_type"],
            ))
        db.flush()
        print(f"  done")

        print("Migrating events...")
        cur.execute("SELECT COUNT(*) FROM events")
        total = cur.fetchone()[0]
        cur.execute("SELECT * FROM events")
        for i, row in enumerate(cur.fetchall()):
            db.merge(Event(
                id=row["id"], camera_id=row["camera_id"], event_type=row["event_type"],
                event_time=_dt(row["event_time"]), raw_subject=row["raw_subject"],
                created_at=_dt(row["created_at"]),
            ))
            if (i + 1) % 1000 == 0:
                db.flush()
                print(f"  {i + 1}/{total}...")
        db.flush()
        print(f"  done ({total} events)")

        print("Resetting PostgreSQL sequences...")
        for table, col in [
            ("branches", "id"), ("nvr_devices", "id"),
            ("routers", "id"), ("cameras", "id"), ("events", "id"),
        ]:
            db.execute(text(
                f"SELECT setval(pg_get_serial_sequence('{table}', '{col}'), "
                f"COALESCE(MAX({col}), 1)) FROM {table}"
            ))

        db.commit()
        print("\nMigration complete!")

    except Exception:
        db.rollback()
        raise
    finally:
        db.close()
        conn.close()


if __name__ == "__main__":
    migrate()
