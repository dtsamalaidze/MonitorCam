"""Ping routers in parallel."""

import logging
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime

from database import SessionLocal, Router, RouterPingLog

log = logging.getLogger("branch_poller")
MAX_WORKERS = 40


def check_branches():
    db = SessionLocal()
    try:
        routers = db.query(Router).all()
        if not routers:
            return
        results: dict[int, dict] = {}
        with ThreadPoolExecutor(max_workers=MAX_WORKERS) as pool:
            futures = {pool.submit(_ping, r.ip): r.id for r in routers}
            for f in as_completed(futures):
                results[futures[f]] = f.result()
        now = datetime.utcnow()
        logs = []
        for router in routers:
            r = results.get(router.id, {})
            router.is_online   = r.get("online", False)
            router.response_ms = r.get("ms")
            router.last_check  = now
            logs.append(RouterPingLog(
                router_id=router.id,
                checked_at=now,
                is_online=r.get("online", False),
                response_ms=r.get("ms"),
            ))
        db.add_all(logs)
        db.commit()
        online = sum(1 for r in results.values() if r.get("online"))
        log.info("Routers: %d/%d reachable", online, len(routers))
    except Exception:
        db.rollback()
        log.exception("Router check failed")
    finally:
        db.close()


def _ping(ip: str) -> dict:
    try:
        t0  = datetime.utcnow()
        cmd = ["ping", "-n", "1", "-w", "3000", ip] if sys.platform == "win32" \
              else ["ping", "-c", "1", "-W", "3", ip]
        rc  = subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=5).returncode
        ms  = int((datetime.utcnow() - t0).total_seconds() * 1000)
        return {"online": rc == 0, "ms": ms if rc == 0 else None}
    except Exception:
        return {"online": False, "ms": None}
