import asyncio
import logging
import os
import re
import shutil
import subprocess
import sys
import threading
import time
from collections import defaultdict
from contextlib import asynccontextmanager
from datetime import datetime, timedelta
from pathlib import Path
from urllib.parse import urlparse as _urlparse, quote as _url_quote

from sqlalchemy import or_, text

import cache
import redis.asyncio as aioredis
from typing import Optional
from fastapi import FastAPI, Request, Form, Query as QParam, Body
from fastapi.responses import HTMLResponse, JSONResponse, RedirectResponse, StreamingResponse
from fastapi.staticfiles import StaticFiles
from fastapi.templating import Jinja2Templates

from auth import AuthMiddleware, create_session, delete_session, get_session, \
    hash_password, verify_password, SESSION_COOKIE, SESSION_TTL
from config import REDIS_URL, DATABASE_URL, MSK_OFFSET, utcnow
from database import init_db, SessionLocal, engine, Branch, BranchContact, NVRDevice, Router, Camera, Event, User, RouterPingLog, AppConfig, get_config, set_config
from nvr_poller import poll_nvr, EVENT_LOST, EVENT_RECOVER, DETECT_LABELS
from branch_poller import check_branches
from seed import seed

logging.basicConfig(level=logging.INFO,
                    format="%(asctime)s  %(levelname)-7s  %(name)s  %(message)s")
log = logging.getLogger("main")

STREAM_DIR          = Path("/tmp/nvr_streams")
STREAM_IDLE_TIMEOUT = 30  # seconds; stream killed if no heartbeat
_CHANNEL_SEC        = "SEC"


class StreamManager:
    def __init__(self):
        self._lock = threading.Lock()
        self._streams: dict[int, dict] = {}
        STREAM_DIR.mkdir(parents=True, exist_ok=True)
        threading.Thread(target=self._watchdog, daemon=True).start()

    def start(self, cam_id: int, rtsp_url: str) -> str:
        with self._lock:
            if cam_id in self._streams:
                self._streams[cam_id]["last_seen"] = time.time()
                return f"/streams/{cam_id}/index.m3u8"
            out_dir = STREAM_DIR / str(cam_id)
            out_dir.mkdir(parents=True, exist_ok=True)
            log_path = out_dir / "ffmpeg.log"
            stderr_f = open(log_path, "wb")
            proc = subprocess.Popen(
                [
                    "ffmpeg", "-y",
                    "-rtsp_transport", "tcp",
                    "-i", rtsp_url,
                    "-c:v", "copy", "-an",
                    "-hls_time", "1",
                    "-hls_list_size", "5",
                    "-hls_flags", "delete_segments+omit_endlist",
                    "-f", "hls",
                    str(out_dir / "index.m3u8"),
                ],
                stdout=subprocess.DEVNULL,
                stderr=stderr_f,
            )
            self._streams[cam_id] = {
                "proc": proc, "last_seen": time.time(),
                "dir": out_dir, "stderr_f": stderr_f, "log_path": log_path,
            }
            log.info("Stream started cam=%s pid=%s", cam_id, proc.pid)
            return f"/streams/{cam_id}/index.m3u8"

    def check_alive(self, cam_id: int) -> tuple[bool, str]:
        """Returns (alive, error_msg_if_dead)."""
        with self._lock:
            s = self._streams.get(cam_id)
            if not s:
                return False, "поток не найден"
            if s["proc"].poll() is None:
                return True, ""
            err = ""
            try:
                s["stderr_f"].flush()
                text = s["log_path"].read_bytes().decode(errors="replace")
                for line in reversed(text.splitlines()):
                    line = line.strip()
                    if line and not line.startswith("frame=") and "Last message" not in line:
                        err = line[-200:]
                        break
            except Exception:
                pass
            self._kill(cam_id)
            return False, err or "ffmpeg завершился с ошибкой"

    def heartbeat(self, cam_id: int):
        with self._lock:
            if cam_id in self._streams:
                self._streams[cam_id]["last_seen"] = time.time()

    def stop(self, cam_id: int):
        with self._lock:
            self._kill(cam_id)

    def shutdown(self):
        with self._lock:
            for cam_id in list(self._streams):
                self._kill(cam_id)

    def _kill(self, cam_id: int):
        s = self._streams.pop(cam_id, None)
        if not s:
            return
        try:
            s["proc"].kill()
            s["proc"].wait(timeout=3)
        except Exception:
            pass
        try:
            s["stderr_f"].close()
        except Exception:
            pass
        shutil.rmtree(s["dir"], ignore_errors=True)
        log.info("Stream stopped cam=%s", cam_id)

    def _watchdog(self):
        while True:
            time.sleep(10)
            now = time.time()
            with self._lock:
                stale = [cid for cid, s in self._streams.items()
                         if now - s["last_seen"] > STREAM_IDLE_TIMEOUT]
            for cid in stale:
                log.info("Stream cam=%s idle timeout, stopping", cid)
                self.stop(cid)


stream_mgr = StreamManager()


@asynccontextmanager
async def lifespan(app: FastAPI):
    init_db()
    with SessionLocal() as db:
        seed(db)
        if db.query(User).count() == 0:
            import os as _os, secrets as _sec, string as _str
            admin_u = _os.environ.get("ADMIN_USERNAME", "admin")
            admin_p = _os.environ.get("ADMIN_PASSWORD") or \
                "".join(_sec.choice(_str.ascii_letters + _str.digits) for _ in range(16))
            db.add(User(username=admin_u, password=hash_password(admin_p), role="admin"))
            db.commit()
            log.info("Initial admin account created")
            print("=" * 60, file=sys.stderr)
            print(f"Initial admin: login={admin_u}  password={admin_p}", file=sys.stderr)
            print("Change the password in /admin/users after first login!", file=sys.stderr)
            print("=" * 60, file=sys.stderr)

    from tasks import poll_nvr_task, check_branches_task
    poll_nvr_task.delay()
    check_branches_task.delay()
    log.info("Initial polls queued")
    yield
    stream_mgr.shutdown()


app = FastAPI(title="NVR Monitor", lifespan=lifespan)
app.add_middleware(AuthMiddleware)
app.mount("/streams", StaticFiles(directory=str(STREAM_DIR)), name="streams")
templates = Jinja2Templates(directory="templates")


# ── helpers ────────────────────────────────────────────────────────────────────

def _fmt(dt: datetime | None) -> str:
    return dt.strftime("%d.%m %H:%M") if dt else ""


def _cam_dict(c: Camera) -> dict:
    return {
        "id":          c.id,
        "channel_id":  c.channel_id,
        "name":        c.name,
        "is_online":   c.is_online,
        "excluded":    c.excluded,
        "detect_label": DETECT_LABELS.get(c.detect_result or "", c.detect_result or ""),
        "last_event_str": _fmt(c.last_event_time),
        "nvr_name":    c.nvr.name if c.nvr else "?",
        "router_ip":   c.router_ip or "",
        "branch_id":   c.branch_id,
    }


def _router_dict(r: Router) -> dict:
    return {
        "id":          r.id,
        "ip":          r.ip,
        "description": r.description or "",
        "branch_id":   r.branch_id,
        "branch_name": r.branch.name if r.branch else "",
        "is_online":   r.is_online,
        "response_ms": r.response_ms,
        "last_check_str": _fmt(r.last_check),
    }


def _rtsp_url(cam: Camera) -> str:
    nvr = cam.nvr
    try:
        n = int(cam.channel_id.lstrip("D"))
        channel = n * 100 + 1
    except ValueError:
        channel = 1
    rtsp_port = nvr.rtsp_port or 554
    return f"rtsp://{nvr.user}:{nvr.password}@{nvr.host}:{rtsp_port}/Streaming/Channels/{channel}"


# ── Auth ───────────────────────────────────────────────────────────────────────

def _is_admin(request: Request) -> bool:
    return getattr(request.state, "user", {}).get("role") == "admin"


@app.get("/login", response_class=HTMLResponse)
def login_page(request: Request):
    token = request.cookies.get(SESSION_COOKIE)
    if token and get_session(token):
        return RedirectResponse("/", status_code=303)
    return templates.TemplateResponse(request, "login.html", {})


@app.post("/login")
def login(request: Request, username: str = Form(...), password: str = Form(...)):
    with SessionLocal() as db:
        user = db.query(User).filter_by(username=username).first()
    if not user or not verify_password(password, user.password):
        return templates.TemplateResponse(
            request, "login.html",
            {"error": "Неверный логин или пароль"},
            status_code=401,
        )
    token    = create_session(user.id, user.username, user.role)
    response = RedirectResponse("/", status_code=303)
    response.set_cookie(SESSION_COOKIE, token, httponly=True, max_age=SESSION_TTL, samesite="lax")
    return response


@app.get("/logout")
def logout(request: Request):
    token = request.cookies.get(SESSION_COOKIE)
    if token:
        delete_session(token)
    response = RedirectResponse("/login", status_code=303)
    response.delete_cookie(SESSION_COOKIE)
    return response


# ── Admin: Users ──────────────────────────────────────────────────────────────

@app.get("/admin/users", response_class=HTMLResponse)
def admin_users(request: Request):
    if not _is_admin(request):
        return RedirectResponse("/", status_code=303)
    with SessionLocal() as db:
        users = db.query(User).order_by(User.username).all()
        rows = [{"id": u.id, "username": u.username, "role": u.role} for u in users]
    return templates.TemplateResponse(request, "admin/users.html", {"users": rows})


@app.post("/admin/users/add")
def add_user(request: Request, username: str = Form(...),
             password: str = Form(...), role: str = Form(default="viewer")):
    if not _is_admin(request):
        return RedirectResponse("/admin/users", status_code=303)
    with SessionLocal() as db:
        if not db.query(User).filter_by(username=username.strip()).first():
            db.add(User(username=username.strip(), password=hash_password(password), role=role))
            db.commit()
    return RedirectResponse("/admin/users", status_code=303)


@app.post("/admin/users/{uid}/edit")
def edit_user(request: Request, uid: int,
              password: str = Form(default=""), role: str = Form(...)):
    if not _is_admin(request):
        return RedirectResponse("/admin/users", status_code=303)
    current_uid = getattr(request.state, "user", {}).get("user_id")
    with SessionLocal() as db:
        u = db.query(User).get(uid)
        if u:
            if password:
                u.password = hash_password(password)
            if not (u.id == current_uid and role != "admin"):
                u.role = role
            db.commit()
    return RedirectResponse("/admin/users", status_code=303)


@app.post("/admin/users/{uid}/delete")
def delete_user(request: Request, uid: int):
    if not _is_admin(request):
        return RedirectResponse("/admin/users", status_code=303)
    current_uid = getattr(request.state, "user", {}).get("user_id")
    if uid == current_uid:
        return RedirectResponse("/admin/users", status_code=303)
    with SessionLocal() as db:
        u = db.query(User).get(uid)
        if u:
            db.delete(u)
            db.commit()
    return RedirectResponse("/admin/users", status_code=303)


# ── Dashboard ──────────────────────────────────────────────────────────────────

def _build_dashboard_data() -> dict:
    with SessionLocal() as db:
        branches_raw = db.query(Branch).order_by(Branch.name).all()
        dashboard_branches = []
        total_cams = online_cams = offline_cams = 0

        for br in branches_raw:
            cams    = [c for c in br.cameras if not c.excluded]
            routers = br.routers

            br_online  = sum(1 for c in cams if c.is_online)
            br_offline = len(cams) - br_online
            total_cams   += len(cams)
            online_cams  += br_online
            offline_cams += br_offline

            rtr_online  = sum(1 for r in routers if r.is_online is True)
            rtr_offline = sum(1 for r in routers if r.is_online is False)

            dashboard_branches.append({
                "id":       br.id,
                "name":     br.name,
                "address":  br.address or "",
                "cams":     [_cam_dict(c) for c in cams],
                "cam_total": len(cams),
                "cam_online": br_online,
                "cam_offline": br_offline,
                "routers":  [_router_dict(r) for r in routers],
                "rtr_online":  rtr_online,
                "rtr_offline": rtr_offline,
                "has_issues": br_offline > 0 or rtr_offline > 0,
            })

        unassigned = [c for c in db.query(Camera)
                      .filter(Camera.branch_id.is_(None), Camera.excluded == False).all()]
        if unassigned:
            un_online  = sum(1 for c in unassigned if c.is_online)
            un_offline = len(unassigned) - un_online
            total_cams   += len(unassigned)
            online_cams  += un_online
            offline_cams += un_offline

        since = utcnow() - timedelta(hours=24)
        stats = {
            "cam_total":        total_cams,
            "cam_online":       online_cams,
            "cam_offline":      offline_cams,
            "branches":         len(branches_raw),
            "branches_no_cams": sum(1 for b in dashboard_branches if b["cam_total"] == 0),
            "rtr_total":        db.query(Router).filter(Router.branch_id.isnot(None)).count(),
            "rtr_online":       db.query(Router).filter(Router.branch_id.isnot(None), Router.is_online == True).count(),
            "rtr_offline":      db.query(Router).filter(Router.branch_id.isnot(None), Router.is_online == False).count(),
        }

        hourly_labels, hourly_lost, hourly_recover = _hourly(db, since)

    return {
        "branches":       dashboard_branches,
        "stats":          stats,
        "hourly_labels":  hourly_labels,
        "hourly_lost":    hourly_lost,
        "hourly_recover": hourly_recover,
    }


@app.get("/", response_class=HTMLResponse)
def dashboard(request: Request):
    ctx = cache.get("dashboard_data") or _build_dashboard_data()
    cache.set("dashboard_data", ctx, ttl=30)
    return templates.TemplateResponse(request, "dashboard.html", ctx)


# ── SSE — real-time camera events ──────────────────────────────────────────────

@app.get("/api/events")
async def sse_events(request: Request):
    async def generator():
        r  = aioredis.from_url(REDIS_URL)
        ps = r.pubsub()
        await ps.subscribe("camera_events")
        try:
            while True:
                if await request.is_disconnected():
                    break
                msg = await ps.get_message(ignore_subscribe_messages=True, timeout=1.0)
                if msg and msg.get("type") == "message":
                    yield f"data: {msg['data']}\n\n"
                else:
                    yield ": keepalive\n\n"
        finally:
            await ps.unsubscribe("camera_events")
            await r.aclose()

    return StreamingResponse(
        generator(),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
    )


# ── Admin: Branches ────────────────────────────────────────────────────────────

@app.get("/admin/branches", response_class=HTMLResponse)
def admin_branches(request: Request):
    with SessionLocal() as db:
        rows = []
        for br in db.query(Branch).order_by(Branch.name).all():
            cams = [c for c in br.cameras if not c.excluded]
            cam_online = sum(1 for c in cams if c.is_online)
            rtr_online = sum(1 for r in br.routers if r.is_online is True)
            rtr_offline = sum(1 for r in br.routers if r.is_online is False)
            rows.append({
                "id":         br.id,
                "name":       br.name,
                "address":    br.address or "",
                "cam_total":  len(cams),
                "cam_online": cam_online,
                "cam_offline": len(cams) - cam_online,
                "rtr_count":  len(br.routers),
                "rtr_online":  rtr_online,
                "rtr_offline": rtr_offline,
            })
    return templates.TemplateResponse(request, "admin/branches.html", {"branches": rows})


@app.get("/admin/branches/{bid}", response_class=HTMLResponse)
def branch_detail(bid: int, request: Request):
    with SessionLocal() as db:
        br = db.query(Branch).get(bid)
        if not br:
            return RedirectResponse("/admin/branches", status_code=303)

        cams = db.query(Camera).filter(
            Camera.excluded == False,
            Camera.channel_id != _CHANNEL_SEC,
            or_(Camera.branch_id == bid, Camera.branch_id.is_(None)),
        ).order_by(Camera.nvr_id, Camera.channel_id).all()

        rtrs = db.query(Router).filter(
            or_(Router.branch_id == bid, Router.branch_id.is_(None)),
        ).order_by(Router.ip).all()

        nvrs = [n.name for n in db.query(NVRDevice).order_by(NVRDevice.name).all()]

        assigned_cam_ids = {c.id for c in br.cameras}
        assigned_rtr_ids = {r.id for r in br.routers}

        cams_data = []
        for c in cams:
            d = _cam_dict(c)
            d["checked"] = c.id in assigned_cam_ids
            cams_data.append(d)

        rtrs_data = []
        for r in rtrs:
            d = _router_dict(r)
            d["checked"] = r.id in assigned_rtr_ids
            rtrs_data.append(d)

        return templates.TemplateResponse(request, "admin/branch_detail.html", {
            "br":   {"id": br.id, "name": br.name, "address": br.address or ""},
            "cams": cams_data,
            "rtrs": rtrs_data,
            "nvrs": nvrs,
        })


@app.post("/admin/branches/{bid}/cameras/save")
def save_branch_cameras(request: Request, bid: int, camera_ids: list[int] = Form(default=[])):
    if not _is_admin(request):
        return RedirectResponse(f"/admin/branches/{bid}", status_code=303)
    with SessionLocal() as db:
        for c in db.query(Camera).filter_by(branch_id=bid).all():
            if c.id not in camera_ids:
                c.branch_id = None
        for cid in camera_ids:
            c = db.query(Camera).get(cid)
            if c:
                c.branch_id = bid
        db.commit()
    return RedirectResponse(f"/admin/branches/{bid}", status_code=303)


@app.post("/admin/branches/{bid}/routers/save")
def save_branch_routers(request: Request, bid: int, router_ids: list[int] = Form(default=[])):
    if not _is_admin(request):
        return RedirectResponse(f"/admin/branches/{bid}", status_code=303)
    with SessionLocal() as db:
        for r in db.query(Router).filter_by(branch_id=bid).all():
            if r.id not in router_ids:
                r.branch_id = None
        for rid in router_ids:
            r = db.query(Router).get(rid)
            if r:
                r.branch_id = bid
        db.commit()
    return RedirectResponse(f"/admin/branches/{bid}", status_code=303)


@app.post("/admin/branches/add")
def add_branch(request: Request, name: str = Form(...), address: str = Form(default="")):
    if not _is_admin(request):
        return RedirectResponse("/admin/branches", status_code=303)
    with SessionLocal() as db:
        db.add(Branch(name=name.strip(), address=address.strip()))
        db.commit()
    return RedirectResponse("/admin/branches", status_code=303)


@app.post("/admin/branches/{bid}/edit")
def edit_branch(request: Request, bid: int, name: str = Form(...), address: str = Form(default="")):
    if not _is_admin(request):
        return RedirectResponse("/admin/branches", status_code=303)
    with SessionLocal() as db:
        br = db.query(Branch).get(bid)
        if br:
            br.name    = name.strip()
            br.address = address.strip()
            db.commit()
    return RedirectResponse("/admin/branches", status_code=303)


@app.post("/admin/branches/{bid}/delete")
def delete_branch(request: Request, bid: int):
    if not _is_admin(request):
        return RedirectResponse("/admin/branches", status_code=303)
    with SessionLocal() as db:
        br = db.query(Branch).get(bid)
        if br:
            db.delete(br)
            db.commit()
    return RedirectResponse("/admin/branches", status_code=303)


# ── Branch contacts (JSON API) ─────────────────────────────────────────────────

@app.get("/admin/branches/{bid}/contacts")
def branch_contacts_list(request: Request, bid: int):
    if not getattr(request.state, "user", None):
        return JSONResponse({"error": "forbidden"}, status_code=403)
    with SessionLocal() as db:
        contacts = db.query(BranchContact).filter_by(branch_id=bid).order_by(BranchContact.id).all()
        return JSONResponse([{"id": c.id, "name": c.name, "telegram": c.telegram or ""} for c in contacts])


@app.post("/admin/branches/{bid}/contacts")
def branch_contacts_add(request: Request, bid: int, body: dict = Body(...)):
    if not _is_admin(request):
        return JSONResponse({"error": "forbidden"}, status_code=403)
    name = (body.get("name") or "").strip()
    telegram = (body.get("telegram") or "").strip()
    if not name:
        return JSONResponse({"error": "Имя обязательно"}, status_code=422)
    with SessionLocal() as db:
        br = db.get(Branch, bid)
        if not br:
            return JSONResponse({"error": "not found"}, status_code=404)
        c = BranchContact(branch_id=bid, name=name, telegram=telegram or None)
        db.add(c)
        db.commit()
        db.refresh(c)
        return JSONResponse({"id": c.id, "name": c.name, "telegram": c.telegram or ""})


@app.put("/admin/branches/{bid}/contacts/{cid}")
def branch_contacts_update(request: Request, bid: int, cid: int, body: dict = Body(...)):
    if not _is_admin(request):
        return JSONResponse({"error": "forbidden"}, status_code=403)
    name = (body.get("name") or "").strip()
    telegram = (body.get("telegram") or "").strip()
    if not name:
        return JSONResponse({"error": "Имя обязательно"}, status_code=422)
    with SessionLocal() as db:
        c = db.query(BranchContact).filter_by(id=cid, branch_id=bid).first()
        if not c:
            return JSONResponse({"error": "not found"}, status_code=404)
        c.name = name
        c.telegram = telegram or None
        db.commit()
        return JSONResponse({"id": c.id, "name": c.name, "telegram": c.telegram or ""})


@app.delete("/admin/branches/{bid}/contacts/{cid}")
def branch_contacts_delete(request: Request, bid: int, cid: int):
    if not _is_admin(request):
        return JSONResponse({"error": "forbidden"}, status_code=403)
    with SessionLocal() as db:
        c = db.query(BranchContact).filter_by(id=cid, branch_id=bid).first()
        if not c:
            return JSONResponse({"error": "not found"}, status_code=404)
        db.delete(c)
        db.commit()
        return JSONResponse({"ok": True})


# ── Admin: NVRs ────────────────────────────────────────────────────────────────

@app.get("/admin/nvrs", response_class=HTMLResponse)
def admin_nvrs(request: Request):
    with SessionLocal() as db:
        rows = []
        for n in db.query(NVRDevice).order_by(NVRDevice.name).all():
            rows.append({
                "id":        n.id,
                "name":      n.name,
                "host":      n.host,
                "port":      n.port,
                "rtsp_port": n.rtsp_port or 554,
                "user":      n.user,
                "password":  n.password,
                "model":     n.model,
                "serial":    n.serial_number or "",
                "enabled":   n.enabled,
                "use_https": n.use_https,
                "last_seen_str": _fmt(n.last_seen),
                "cam_count": db.query(Camera).filter_by(nvr_id=n.id).count(),
            })
    return templates.TemplateResponse(request, "admin/nvrs.html", {"nvrs": rows})


@app.post("/admin/nvrs/add")
def add_nvr(request: Request, name: str = Form(...), host: str = Form(...),
            port: int = Form(default=80), rtsp_port: int = Form(default=554),
            user: str = Form(default="viewer"),
            password: str = Form(...), model: str = Form(default="hikvision_isapi"),
            use_https: str = Form(default="0")):
    if not _is_admin(request):
        return RedirectResponse("/admin/nvrs", status_code=303)
    with SessionLocal() as db:
        db.add(NVRDevice(name=name.strip(), host=host.strip(), port=port,
                         rtsp_port=rtsp_port, user=user.strip(), password=password,
                         model=model, use_https=(use_https == "1")))
        db.commit()
    return RedirectResponse("/admin/nvrs", status_code=303)


@app.post("/admin/nvrs/{nid}/edit")
def edit_nvr(request: Request, nid: int, name: str = Form(...), host: str = Form(...),
             port: int = Form(default=80), rtsp_port: int = Form(default=554),
             user: str = Form(default="viewer"),
             password: str = Form(...), model: str = Form(default="hikvision_isapi"),
             enabled: str = Form(default="1"), use_https: str = Form(default="0")):
    if not _is_admin(request):
        return RedirectResponse("/admin/nvrs", status_code=303)
    with SessionLocal() as db:
        n = db.query(NVRDevice).get(nid)
        if n:
            n.name = name.strip(); n.host = host.strip(); n.port = port
            n.rtsp_port = rtsp_port
            n.user = user.strip(); n.password = password; n.model = model
            n.enabled = (enabled == "1")
            n.use_https = (use_https == "1")
            db.commit()
    return RedirectResponse("/admin/nvrs", status_code=303)


@app.post("/admin/nvrs/{nid}/delete")
def delete_nvr(request: Request, nid: int):
    if not _is_admin(request):
        return RedirectResponse("/admin/nvrs", status_code=303)
    with SessionLocal() as db:
        n = db.query(NVRDevice).get(nid)
        if n:
            db.delete(n)
            db.commit()
    return RedirectResponse("/admin/nvrs", status_code=303)


# ── Admin: Cameras ─────────────────────────────────────────────────────────────

@app.get("/admin/cameras", response_class=HTMLResponse)
def admin_cameras(request: Request):
    with SessionLocal() as db:
        cameras = db.query(Camera).order_by(Camera.nvr_id, Camera.channel_id).all()
        branches = db.query(Branch).order_by(Branch.name).all()
        nvrs     = db.query(NVRDevice).order_by(NVRDevice.name).all()
        cams = [_cam_dict(c) for c in cameras]
        blist = [{"id": b.id, "name": b.name} for b in branches]
        nlist = [n.name for n in nvrs]
    return templates.TemplateResponse(request, "admin/cameras.html",
                                      {"cams": cams, "branches": blist, "nvrs": nlist})


@app.post("/admin/cameras/{cid}/branch")
def set_cam_branch(request: Request, cid: int, branch_id: str = Form(default="")):
    if not _is_admin(request):
        return RedirectResponse("/admin/cameras", status_code=303)
    with SessionLocal() as db:
        c = db.query(Camera).get(cid)
        if c:
            c.branch_id = int(branch_id) if branch_id else None
            db.commit()
    return RedirectResponse("/admin/cameras", status_code=303)


@app.post("/admin/cameras/{cid}/exclude")
def toggle_exclude(request: Request, cid: int, excluded: str = Form(default="0")):
    if not _is_admin(request):
        return RedirectResponse("/admin/cameras", status_code=303)
    with SessionLocal() as db:
        c = db.query(Camera).get(cid)
        if c:
            c.excluded = (excluded == "1")
            db.commit()
    return RedirectResponse("/admin/cameras", status_code=303)


# ── Camera stats ──────────────────────────────────────────────────────────────

@app.get("/cameras/{cid}/stats", response_class=HTMLResponse)
def camera_stats(
    cid: int, request: Request,
    period: str = QParam(default="30d"),
    date_from: Optional[str] = QParam(default=None),
    date_to:   Optional[str] = QParam(default=None),
):
    with SessionLocal() as db:
        cam = db.query(Camera).get(cid)
        if not cam:
            return RedirectResponse("/admin/cameras", status_code=303)

        branch = db.query(Branch).get(cam.branch_id) if cam.branch_id else None

        events_raw = (
            db.query(Event)
            .filter_by(camera_id=cid)
            .filter(Event.event_type.in_([EVENT_LOST, EVENT_RECOVER]))
            .order_by(Event.event_time.asc())
            .all()
        )

        now = utcnow()

        # ── Resolve selected period ────────────────────────────────────────
        def _parse_dt(s: str) -> datetime:
            for fmt in ("%Y-%m-%dT%H:%M", "%Y-%m-%d"):
                try:
                    return datetime.strptime(s, fmt)
                except ValueError:
                    pass
            return now

        if period == "day" and date_from:
            p_since = _parse_dt(date_from).replace(hour=0, minute=0, second=0, microsecond=0)
            p_until = p_since + timedelta(days=1)
            p_label = p_since.strftime("%d.%m.%Y")
        elif period == "week" and date_from:
            p_since = _parse_dt(date_from).replace(hour=0, minute=0, second=0, microsecond=0)
            p_until = p_since + timedelta(days=7)
            p_label = f"{p_since.strftime('%d.%m')} – {(p_until - timedelta(days=1)).strftime('%d.%m.%Y')}"
        elif period == "custom" and date_from and date_to:
            p_since = _parse_dt(date_from)
            p_until = _parse_dt(date_to)
            p_label = f"{p_since.strftime('%d.%m.%Y %H:%M')} – {p_until.strftime('%d.%m.%Y %H:%M')}"
        elif period == "all":
            p_since = datetime.min
            p_until = now
            p_label = "Весь период"
        else:  # 24h / 7d / 30d (default)
            days_map = {"24h": timedelta(hours=24), "7d": timedelta(days=7), "30d": timedelta(days=30)}
            delta = days_map.get(period, timedelta(days=30))
            p_since = now - delta
            p_until = now
            p_label = {"24h": "24 часа", "7d": "7 дней", "30d": "30 дней"}.get(period, "30 дней")

        # ── Helpers ───────────────────────────────────────────────────────
        def calc_downtime(since: datetime, until: datetime = now) -> int:
            total = 0
            relevant = [e for e in events_raw if since <= e.event_time < until]
            if cam.is_online is False and not any(e.event_type == EVENT_LOST for e in relevant):
                outage_start = cam.last_event_time or since
                synth_time = max(outage_start, since)
                relevant = [type('E', (), {'event_type': EVENT_LOST, 'event_time': synth_time})()] + relevant
            for i, e in enumerate(relevant):
                if e.event_type != EVENT_LOST:
                    continue
                nxt = next((x for x in relevant[i+1:] if x.event_type == EVENT_RECOVER), None)
                end = min(nxt.event_time if nxt else now, until)
                total += int((end - e.event_time).total_seconds())
            return total

        def calc_overlap(lost_t, recover_t, seg_start, seg_end) -> int:
            s  = max(lost_t, seg_start)
            en = min(recover_t, seg_end)
            return int((en - s).total_seconds()) if s < en else 0

        # ── Summary stats (always fixed windows) ─────────────────────────
        dt_24h = calc_downtime(now - timedelta(hours=24))
        dt_7d  = calc_downtime(now - timedelta(days=7))
        dt_30d = calc_downtime(now - timedelta(days=30))
        dt_all = calc_downtime(datetime.min)

        monitoring_start = events_raw[0].event_time if events_raw else (cam.last_event_time or now)
        monitoring_sec   = max(1, int((now - monitoring_start).total_seconds()))
        uptime_pct       = round(max(0, monitoring_sec - dt_all) / monitoring_sec * 100, 1)

        current_outage = None
        if not cam.is_online:
            last_lost = next((e for e in reversed(events_raw) if e.event_type == EVENT_LOST), None)
            if last_lost:
                current_outage = int((now - last_lost.event_time).total_seconds())
            elif cam.last_event_time:
                current_outage = int((now - cam.last_event_time).total_seconds())

        # ── Selected-period stats ─────────────────────────────────────────
        period_dt = calc_downtime(p_since, p_until)
        period_span_sec = max(1, int((p_until - p_since).total_seconds()))
        period_uptime = round(max(0, period_span_sec - period_dt) / period_span_sec * 100, 1)
        period_events_count = sum(
            1 for e in events_raw
            if p_since <= e.event_time < p_until and e.event_type == EVENT_LOST
        )

        # ── Event list filtered by period ─────────────────────────────────
        filtered_raw = [e for e in events_raw if p_since <= e.event_time < p_until]
        events = []
        for i, e in enumerate(filtered_raw):
            duration_sec = None
            if e.event_type == EVENT_LOST:
                nxt = next((x for x in filtered_raw[i+1:] if x.event_type == EVENT_RECOVER), None)
                if nxt:
                    duration_sec = int((nxt.event_time - e.event_time).total_seconds())
                elif cam.is_online is False and p_until >= now:
                    duration_sec = int((now - e.event_time).total_seconds())
            events.append({
                "time_str":    e.event_time.strftime("%d.%m.%Y %H:%M:%S"),
                "type":        e.event_type,
                "duration_sec": duration_sec,
                "duration_str": _fmt_duration(duration_sec) if duration_sec else (
                    "сейчас" if e.event_type == EVENT_LOST and not cam.is_online else "—"),
            })
        events.reverse()

        # ── Router ping history for the camera's router ───────────────────
        router_obj = db.query(Router).filter_by(ip=cam.router_ip).first() if cam.router_ip else None
        ping_logs: list = []
        if router_obj:
            ping_logs = (
                db.query(RouterPingLog)
                .filter(
                    RouterPingLog.router_id == router_obj.id,
                    RouterPingLog.checked_at >= p_since,
                    RouterPingLog.checked_at < p_until,
                )
                .order_by(RouterPingLog.checked_at.asc())
                .all()
            )

        # ── Chart + Timeline data ─────────────────────────────────────────
        span_days = (p_until - p_since).days if p_until > p_since else 1

        # "pings"   — day view: one bar per individual ping
        # "stacked" — multi-day: one bar per day/week, split green/red by uptime %
        timeline_mode = "pings" if (period == "day" or span_days <= 2) else "stacked"

        chart_labels:      list[str]   = []
        chart_data:        list[float] = []
        timeline_segments: list[dict]  = []

        if timeline_mode == "pings":
            # Scan events_raw and ping_logs together (both sorted asc) to determine
            # camera status at each ping timestamp without O(n*m) cost.
            ev_idx = 0
            cur_cam_online = True  # assume online before first recorded event
            for ping in ping_logs:
                while ev_idx < len(events_raw) and events_raw[ev_idx].event_time <= ping.checked_at:
                    cur_cam_online = (events_raw[ev_idx].event_type == EVENT_RECOVER)
                    ev_idx += 1
                timeline_segments.append({
                    "label":      ping.checked_at.strftime("%H:%M"),
                    "cam_online": cur_cam_online,
                    "response_ms": ping.response_ms,
                })
            # Hourly aggregation kept for chart_labels/chart_data (legacy aliases)
            for h in range(24):
                seg_s = p_since.replace(hour=h, minute=0, second=0, microsecond=0)
                seg_e = seg_s + timedelta(hours=1)
                dt_sec = sum(
                    calc_overlap(
                        e.event_time,
                        next((x.event_time for x in events_raw[j + 1:] if x.event_type == EVENT_RECOVER), now),
                        seg_s, seg_e,
                    )
                    for j, e in enumerate(events_raw) if e.event_type == EVENT_LOST
                )
                chart_labels.append(f"{h:02d}:00")
                chart_data.append(round(dt_sec / 60, 1))

        else:
            def _stacked_bucket(seg_s: datetime, seg_e: datetime, label: str) -> None:
                dt_sec = sum(
                    calc_overlap(
                        e.event_time,
                        next((x.event_time for x in events_raw[j + 1:] if x.event_type == EVENT_RECOVER), now),
                        seg_s, seg_e,
                    )
                    for j, e in enumerate(events_raw) if e.event_type == EVENT_LOST
                )
                chart_labels.append(label)
                chart_data.append(round(dt_sec / 60, 1))

                span_sec = max(1, (seg_e - seg_s).total_seconds())
                online_ratio = round(max(0.0, span_sec - dt_sec) / span_sec, 3)

                bucket_pings = [
                    p for p in ping_logs
                    if seg_s <= p.checked_at < seg_e and p.is_online and p.response_ms
                ]
                avg_ms = (
                    round(sum(p.response_ms for p in bucket_pings) / len(bucket_pings))
                    if bucket_pings else None
                )
                timeline_segments.append({
                    "label":        label,
                    "online_ratio": online_ratio,
                    "avg_ms":       avg_ms,
                    "downtime_min": round(dt_sec / 60, 1),
                })

            if span_days <= 93:
                cur = p_since.replace(hour=0, minute=0, second=0, microsecond=0)
                while cur < p_until:
                    _stacked_bucket(cur, cur + timedelta(days=1), cur.strftime("%d.%m"))
                    cur += timedelta(days=1)
            else:
                cur = p_since.replace(hour=0, minute=0, second=0, microsecond=0)
                while cur < p_until:
                    _stacked_bucket(cur, cur + timedelta(days=7), cur.strftime("%d.%m"))
                    cur += timedelta(days=7)

        nvr_name = cam.nvr.name if cam.nvr else "?"

        return templates.TemplateResponse(request, "camera_stats.html", {
        "cam": {
            "id":           cam.id,
            "name":         cam.name,
            "channel_id":   cam.channel_id,
            "nvr_name":     nvr_name,
            "branch":       branch.name if branch else "—",
            "is_online":    cam.is_online,
            "router_ip":    cam.router_ip or "",
            "detect_label": DETECT_LABELS.get(cam.detect_result or "", cam.detect_result or ""),
            "last_event_str": _fmt(cam.last_event_time),
        },
        "events": events,
        "filter": {
            "period":    period,
            "date_from": date_from or "",
            "date_to":   date_to   or "",
            "label":     p_label,
        },
        "stats": {
            "dt_24h":  _fmt_duration(dt_24h),
            "dt_7d":   _fmt_duration(dt_7d),
            "dt_30d":  _fmt_duration(dt_30d),
            "dt_all":  _fmt_duration(dt_all),
            "current_outage": _fmt_duration(current_outage) if current_outage else None,
            "uptime_pct": uptime_pct,
            "total_events": len(events_raw),
        },
        "period_stats": {
            "dt":         _fmt_duration(period_dt),
            "uptime_pct": period_uptime,
            "incidents":  period_events_count,
            "label":      p_label,
        },
        "chart_labels":      chart_labels,
        "chart_data":        chart_data,
        "timeline_segments": timeline_segments,
        "timeline_mode":     timeline_mode,
    })


def _fmt_duration(sec: int | None) -> str:
    if sec is None or sec <= 0:
        return "0"
    if sec < 60:
        return f"{sec}с"
    if sec < 3600:
        return f"{sec // 60}м {sec % 60}с"
    h = sec // 3600
    m = (sec % 3600) // 60
    if h < 24:
        return f"{h}ч {m}м"
    d = h // 24
    h = h % 24
    return f"{d}д {h}ч {m}м"


# ── Admin: Routers ─────────────────────────────────────────────────────────────

@app.get("/admin/routers", response_class=HTMLResponse)
def admin_routers(request: Request):
    with SessionLocal() as db:
        routers  = db.query(Router).order_by(Router.ip).all()
        branches = db.query(Branch).order_by(Branch.name).all()
        cam_ips  = {c.router_ip for c in db.query(Camera.router_ip).distinct() if c.router_ip}
        rtr_ips  = {r.ip for r in routers}
        suggest  = sorted(cam_ips - rtr_ips)
        rows     = [_router_dict(r) for r in routers]
        blist    = [{"id": b.id, "name": b.name} for b in branches]
    return templates.TemplateResponse(request, "admin/routers.html",
                                      {"routers": rows, "branches": blist, "suggest": suggest})


@app.post("/admin/routers/add")
def add_router(request: Request, ip: str = Form(...), description: str = Form(default=""),
               branch_id: str = Form(default="")):
    if not _is_admin(request):
        return RedirectResponse("/admin/routers", status_code=303)
    with SessionLocal() as db:
        db.add(Router(ip=ip.strip(), description=description.strip(),
                      branch_id=int(branch_id) if branch_id else None))
        db.commit()
    return RedirectResponse("/admin/routers", status_code=303)


@app.post("/admin/routers/import")
def import_routers(request: Request, ips: list[str] = Form(default=[])):
    if not _is_admin(request):
        return RedirectResponse("/admin/routers", status_code=303)
    with SessionLocal() as db:
        existing = {r.ip for r in db.query(Router).all()}
        for ip in ips:
            if ip not in existing:
                db.add(Router(ip=ip.strip()))
        db.commit()
    return RedirectResponse("/admin/routers", status_code=303)


@app.post("/admin/routers/{rid}/edit")
def edit_router(request: Request, rid: int, ip: str = Form(...), description: str = Form(default=""),
                branch_id: str = Form(default="")):
    if not _is_admin(request):
        return RedirectResponse("/admin/routers", status_code=303)
    with SessionLocal() as db:
        r = db.query(Router).get(rid)
        if r:
            r.ip          = ip.strip()
            r.description = description.strip()
            r.branch_id   = int(branch_id) if branch_id else None
            db.commit()
    return RedirectResponse("/admin/routers", status_code=303)


@app.post("/admin/routers/{rid}/delete")
def delete_router(request: Request, rid: int):
    if not _is_admin(request):
        return RedirectResponse("/admin/routers", status_code=303)
    with SessionLocal() as db:
        r = db.query(Router).get(rid)
        if r:
            db.delete(r)
            db.commit()
    return RedirectResponse("/admin/routers", status_code=303)


# ── API ────────────────────────────────────────────────────────────────────────

@app.get("/api/stats")
def api_stats():
    with SessionLocal() as db:
        cams    = db.query(Camera).filter(Camera.excluded == False).all()
        routers = db.query(Router).filter(Router.branch_id.isnot(None)).all()
        since   = utcnow() - timedelta(hours=24)
        return {
            "cameras":      len(cams),
            "online":       sum(1 for c in cams if c.is_online),
            "offline":      sum(1 for c in cams if not c.is_online),
            "routers":      len(routers),
            "rtr_online":   sum(1 for r in routers if r.is_online),
            "events_24h":   db.query(Event).filter(Event.event_time >= since).count(),
        }


@app.post("/api/poll")
def api_poll(request: Request):
    if not _is_admin(request):
        return JSONResponse({"error": "forbidden"}, status_code=403)
    poll_nvr()
    check_branches()
    cache.delete("dashboard_data")
    return {"ok": True}


# ── Export ────────────────────────────────────────────────────────────────────

def _xlsx_response(wb, filename: str):
    import io
    from fastapi.responses import Response
    buf = io.BytesIO()
    wb.save(buf)
    buf.seek(0)
    return Response(
        content=buf.read(),
        media_type="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
        headers={"Content-Disposition": f'attachment; filename="{filename}"'},
    )


@app.get("/export/cameras.xlsx")
def export_cameras():
    from openpyxl import Workbook
    from openpyxl.styles import Font, PatternFill, Alignment
    with SessionLocal() as db:
        cameras = db.query(Camera).order_by(Camera.nvr_id, Camera.channel_id).all()
        branches = {b.id: b.name for b in db.query(Branch).all()}
        wb = Workbook()
        ws = wb.active
        ws.title = "Камеры"
        header_fill = PatternFill("solid", fgColor="1E293B")
        header_font = Font(bold=True, color="F1F5F9")
        headers = ["ID", "Название", "Канал", "NVR", "Филиал", "IP роутера",
                   "Статус", "Исключена", "Последнее событие"]
        for col, h in enumerate(headers, 1):
            cell = ws.cell(row=1, column=col, value=h)
            cell.font = header_font
            cell.fill = header_fill
            cell.alignment = Alignment(horizontal="center")
        for row, c in enumerate(cameras, 2):
            ws.cell(row=row, column=1, value=c.id)
            ws.cell(row=row, column=2, value=c.name)
            ws.cell(row=row, column=3, value=c.channel_id)
            ws.cell(row=row, column=4, value=c.nvr.name if c.nvr else "")
            ws.cell(row=row, column=5, value=branches.get(c.branch_id, "Без филиала"))
            ws.cell(row=row, column=6, value=c.router_ip or "")
            ws.cell(row=row, column=7, value="Онлайн" if c.is_online else "Оффлайн")
            ws.cell(row=row, column=8, value="Да" if c.excluded else "Нет")
            ws.cell(row=row, column=9, value=_fmt(c.last_event_time))
        for col in ws.columns:
            ws.column_dimensions[col[0].column_letter].width = max(
                len(str(c.value or "")) for c in col) + 3
    return _xlsx_response(wb, "cameras.xlsx")


@app.get("/export/routers.xlsx")
def export_routers():
    from openpyxl import Workbook
    from openpyxl.styles import Font, PatternFill, Alignment
    with SessionLocal() as db:
        routers = db.query(Router).order_by(Router.ip).all()
        wb = Workbook()
        ws = wb.active
        ws.title = "Роутеры"
        header_fill = PatternFill("solid", fgColor="1E293B")
        header_font = Font(bold=True, color="F1F5F9")
        headers = ["ID", "IP", "Описание", "Филиал", "Статус", "Пинг (мс)", "Последняя проверка"]
        for col, h in enumerate(headers, 1):
            cell = ws.cell(row=1, column=col, value=h)
            cell.font = header_font
            cell.fill = header_fill
            cell.alignment = Alignment(horizontal="center")
        for row, r in enumerate(routers, 2):
            ws.cell(row=row, column=1, value=r.id)
            ws.cell(row=row, column=2, value=r.ip)
            ws.cell(row=row, column=3, value=r.description or "")
            ws.cell(row=row, column=4, value=r.branch.name if r.branch else "Без филиала")
            ws.cell(row=row, column=5, value="Доступен" if r.is_online else ("Недоступен" if r.is_online is not None else "Не проверен"))
            ws.cell(row=row, column=6, value=r.response_ms)
            ws.cell(row=row, column=7, value=_fmt(r.last_check))
        for col in ws.columns:
            ws.column_dimensions[col[0].column_letter].width = max(
                len(str(c.value or "")) for c in col) + 3
    return _xlsx_response(wb, "routers.xlsx")


@app.get("/export/events.xlsx")
def export_events():
    from openpyxl import Workbook
    from openpyxl.styles import Font, PatternFill, Alignment
    with SessionLocal() as db:
        events = db.query(Event).order_by(Event.event_time.desc()).limit(10000).all()
        cam_map = {c.id: c for c in db.query(Camera).all()}
        wb = Workbook()
        ws = wb.active
        ws.title = "События"
        header_fill = PatternFill("solid", fgColor="1E293B")
        header_font = Font(bold=True, color="F1F5F9")
        headers = ["ID", "Время", "Тип события", "Камера", "Канал", "NVR"]
        for col, h in enumerate(headers, 1):
            cell = ws.cell(row=1, column=col, value=h)
            cell.font = header_font
            cell.fill = header_fill
            cell.alignment = Alignment(horizontal="center")
        for row, e in enumerate(events, 2):
            cam = cam_map.get(e.camera_id)
            ws.cell(row=row, column=1, value=e.id)
            ws.cell(row=row, column=2, value=e.event_time.strftime("%d.%m.%Y %H:%M:%S") if e.event_time else "")
            ws.cell(row=row, column=3, value="Потеря сигнала" if e.event_type == EVENT_LOST else "Восстановление")
            ws.cell(row=row, column=4, value=cam.name if cam else f"cam#{e.camera_id}")
            ws.cell(row=row, column=5, value=cam.channel_id if cam else "")
            ws.cell(row=row, column=6, value=cam.nvr.name if cam and cam.nvr else "")
        for col in ws.columns:
            ws.column_dimensions[col[0].column_letter].width = max(
                len(str(c.value or "")) for c in col) + 3
    return _xlsx_response(wb, "events.xlsx")


# ── Charts ─────────────────────────────────────────────────────────────────────

def _hourly(db, since: datetime):
    events = db.query(Event).filter(
        Event.event_time >= since,
        Event.event_type.in_([EVENT_LOST, EVENT_RECOVER])
    ).all()
    lost_h: dict[int, int] = defaultdict(int)
    rec_h:  dict[int, int] = defaultdict(int)
    now = utcnow()
    for e in events:
        b = 23 - int((now - e.event_time).total_seconds() // 3600)
        if 0 <= b <= 23:
            (lost_h if e.event_type == EVENT_LOST else rec_h)[b] += 1
    labels = [(now - timedelta(hours=23 - i)).strftime("%H:00") for i in range(24)]
    return labels, [lost_h[i] for i in range(24)], [rec_h[i] for i in range(24)]


# ── Admin: Database Maintenance ──────────────────────────────────────────────

_BACKUP_DIR = Path(os.environ.get("BACKUP_DIR", "/app/data/backups"))
_IS_PG      = DATABASE_URL.startswith("postgresql")


def _pg_params() -> dict:
    p = _urlparse(DATABASE_URL)
    return {
        "host":     p.hostname or "db",
        "port":     str(p.port or 5432),
        "user":     p.username or "postgres",
        "password": p.password or "",
        "dbname":   p.path.lstrip("/"),
    }


def _fmt_bytes(b: int) -> str:
    for unit in ("Б", "КБ", "МБ", "ГБ"):
        if b < 1024:
            return f"{b:.0f} {unit}"
        b /= 1024
    return f"{b:.1f} ТБ"


def _maintenance_exec(sql: str) -> None:
    """Execute SQL outside any transaction (required for VACUUM / REINDEX)."""
    raw = engine.raw_connection()
    try:
        raw.set_isolation_level(0)  # AUTOCOMMIT
        cur = raw.cursor()
        cur.execute(sql)
        cur.close()
    finally:
        raw.close()


def _db_tables() -> tuple[list[dict], str, str, str]:
    """Return (tables, db_size, db_version, db_name). Postgres only."""
    with SessionLocal() as db:
        rows = db.execute(text("""
            SELECT relname,
                   n_live_tup, n_dead_tup,
                   pg_size_pretty(pg_total_relation_size(relid)) AS total_size,
                   pg_total_relation_size(relid) AS total_bytes,
                   last_vacuum, last_autovacuum,
                   last_analyze, last_autoanalyze
            FROM pg_stat_user_tables
            ORDER BY total_bytes DESC
        """)).fetchall()
        tables = [dict(r._mapping) for r in rows]

        db_size = db.execute(text(
            "SELECT pg_size_pretty(pg_database_size(current_database()))"
        )).scalar() or "—"

        ver_raw = db.execute(text("SELECT version()")).scalar() or ""
        db_ver = ver_raw.split(",")[0]

        pg_name = _pg_params()["dbname"]
    return tables, db_size, db_ver, pg_name


@app.get("/admin/database", response_class=HTMLResponse)
def admin_database(request: Request,
                   msg: str  = QParam(default=""),
                   err: str  = QParam(default="")):
    if not _is_admin(request):
        return RedirectResponse("/", status_code=303)

    tables, db_size, db_ver, pg_name = ([], "—", "—", "—")
    if _IS_PG:
        try:
            tables, db_size, db_ver, pg_name = _db_tables()
        except Exception as exc:
            err = err or str(exc)[:120]

    backups: list[dict] = []
    if _BACKUP_DIR.exists():
        for f in sorted(_BACKUP_DIR.glob("backup_*.sql"), reverse=True):
            st = f.stat()
            backups.append({
                "name":  f.name,
                "size":  _fmt_bytes(st.st_size),
                "mtime": datetime.fromtimestamp(st.st_mtime).strftime("%d.%m.%Y %H:%M"),
            })

    return templates.TemplateResponse(request, "admin/database.html", {
        "is_pg":      _IS_PG,
        "tables":     tables,
        "db_size":    db_size,
        "db_version": db_ver,
        "pg_name":    pg_name,
        "backups":    backups,
        "autotrim":   _autotrim_settings(),
        "msg":        msg,
        "err":        err,
    })


def _pg_dump_cmd(mode: str) -> list[str]:
    p = _pg_params()
    cmd = ["pg_dump", "-h", p["host"], "-p", p["port"], "-U", p["user"],
           "--no-password", "--format=plain"]
    if mode == "migration":
        cmd += ["--clean", "--if-exists"]
    cmd.append(p["dbname"])
    return cmd


def _pg_env() -> dict:
    return {**os.environ, "PGPASSWORD": _pg_params()["password"]}


@app.post("/admin/database/backup/download")
def db_backup_download(request: Request, mode: str = Form(default="plain")):
    if not _is_admin(request):
        return JSONResponse({"error": "forbidden"}, status_code=403)
    if not _IS_PG:
        return JSONResponse({"error": "PostgreSQL only"}, status_code=400)

    ts = utcnow().strftime("%Y%m%d_%H%M%S")
    suffix = "_migration" if mode == "migration" else ""
    filename = f"backup_{ts}{suffix}.sql"

    try:
        proc = subprocess.Popen(_pg_dump_cmd(mode),
                                stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
                                env=_pg_env())
    except FileNotFoundError:
        return RedirectResponse(
            "/admin/database?err=" + _url_quote("pg_dump не найден в контейнере"),
            status_code=303)

    def _stream():
        try:
            while chunk := proc.stdout.read(65536):
                yield chunk
        finally:
            proc.stdout.close()
            proc.wait()

    return StreamingResponse(
        _stream(),
        media_type="application/octet-stream",
        headers={"Content-Disposition": f'attachment; filename="{filename}"'},
    )


@app.post("/admin/database/backup/save")
async def db_backup_save(request: Request, mode: str = Form(default="plain")):
    if not _is_admin(request):
        return RedirectResponse("/admin/database", status_code=303)
    if not _IS_PG:
        return RedirectResponse("/admin/database?err=PostgreSQL+only", status_code=303)

    ts = utcnow().strftime("%Y%m%d_%H%M%S")
    suffix = "_migration" if mode == "migration" else ""
    filename = f"backup_{ts}{suffix}.sql"

    _BACKUP_DIR.mkdir(parents=True, exist_ok=True)

    def _run_dump():
        return subprocess.run(_pg_dump_cmd(mode), capture_output=True,
                              env=_pg_env(), timeout=600)

    try:
        result = await asyncio.to_thread(_run_dump)
    except FileNotFoundError:
        return RedirectResponse(
            "/admin/database?err=" + _url_quote("pg_dump не найден в контейнере"),
            status_code=303)
    except subprocess.TimeoutExpired:
        return RedirectResponse("/admin/database?err=Timeout+%28600s%29", status_code=303)

    if result.returncode != 0:
        err_text = result.stderr.decode(errors="replace")[:120]
        return RedirectResponse(
            "/admin/database?err=" + _url_quote(err_text), status_code=303)

    (_BACKUP_DIR / filename).write_bytes(result.stdout)
    return RedirectResponse(f"/admin/database?msg=saved:{filename}", status_code=303)


@app.get("/admin/database/backup/{filename}")
def db_backup_serve(request: Request, filename: str):
    if not _is_admin(request):
        return JSONResponse({"error": "forbidden"}, status_code=403)
    safe = Path(filename).name
    fpath = _BACKUP_DIR / safe
    if not fpath.exists() or not safe.endswith(".sql"):
        return JSONResponse({"error": "not found"}, status_code=404)

    def _iter():
        with open(fpath, "rb") as f:
            while chunk := f.read(65536):
                yield chunk

    return StreamingResponse(
        _iter(),
        media_type="application/octet-stream",
        headers={"Content-Disposition": f'attachment; filename="{safe}"'},
    )


@app.post("/admin/database/backup/{filename}/delete")
def db_backup_delete(request: Request, filename: str):
    if not _is_admin(request):
        return RedirectResponse("/admin/database", status_code=303)
    safe = Path(filename).name
    fpath = _BACKUP_DIR / safe
    if fpath.exists() and safe.endswith(".sql"):
        fpath.unlink()
    return RedirectResponse("/admin/database?msg=deleted", status_code=303)


@app.post("/admin/database/vacuum")
def db_vacuum(request: Request, mode: str = Form(default="normal")):
    if not _is_admin(request):
        return RedirectResponse("/admin/database", status_code=303)
    if not _IS_PG:
        return RedirectResponse("/admin/database?err=PostgreSQL+only", status_code=303)
    sql = "VACUUM FULL ANALYZE" if mode == "full" else "VACUUM ANALYZE"
    try:
        _maintenance_exec(sql)
        msg = "vacuum_full" if mode == "full" else "vacuum"
    except Exception as exc:
        return RedirectResponse(
            "/admin/database?err=" + _url_quote(str(exc)[:120]), status_code=303)
    return RedirectResponse(f"/admin/database?msg={msg}", status_code=303)


@app.post("/admin/database/reindex")
def db_reindex(request: Request):
    if not _is_admin(request):
        return RedirectResponse("/admin/database", status_code=303)
    if not _IS_PG:
        return RedirectResponse("/admin/database?err=PostgreSQL+only", status_code=303)
    try:
        dbname = _pg_params()["dbname"]
        if not re.match(r'^[A-Za-z0-9_]+$', dbname):
            raise ValueError(f"Unsafe database name: {dbname!r}")
        _maintenance_exec(f"REINDEX DATABASE {dbname}")
    except Exception as exc:
        return RedirectResponse(
            "/admin/database?err=" + _url_quote(str(exc)[:120]), status_code=303)
    return RedirectResponse("/admin/database?msg=reindex", status_code=303)


@app.post("/admin/database/truncate")
def db_truncate(request: Request,
                table: str = Form(...),
                days:  int = Form(default=30)):
    if not _is_admin(request):
        return RedirectResponse("/admin/database", status_code=303)
    if table not in ("router_ping_log", "events"):
        return RedirectResponse("/admin/database?err=invalid+table", status_code=303)

    cutoff = utcnow() - timedelta(days=days)
    col = "checked_at" if table == "router_ping_log" else "event_time"

    with SessionLocal() as db:
        try:
            result = db.execute(
                text(f"DELETE FROM {table} WHERE {col} < :cutoff"),
                {"cutoff": cutoff},
            )
            db.commit()
            deleted = result.rowcount
        except Exception as exc:
            db.rollback()
            return RedirectResponse(
                "/admin/database?err=" + _url_quote(str(exc)[:120]), status_code=303)
    return RedirectResponse(f"/admin/database?msg=truncated:{deleted}", status_code=303)


# ── Admin: Notifications ──────────────────────────────────────────────────────

def _notify_cfg() -> dict:
    last_sent = get_config("notify_last_sent", "")
    last_sent_fmt = ""
    if last_sent:
        try:
            last_sent_fmt = (
                datetime.fromisoformat(last_sent) + MSK_OFFSET
            ).strftime("%d.%m.%Y %H:%M") + " MSK"
        except ValueError:
            last_sent_fmt = last_sent
    return {
        "telegram_enabled":  get_config("notify_telegram_enabled",      "0") == "1",
        "telegram_token":    get_config("notify_telegram_token",         ""),
        "telegram_chat_ids": get_config("notify_telegram_chat_ids",      ""),
        "email_enabled":     get_config("notify_email_enabled",          "0") == "1",
        "smtp_host":         get_config("notify_smtp_host",              ""),
        "smtp_port":         get_config("notify_smtp_port",              "587"),
        "smtp_user":         get_config("notify_smtp_user",              ""),
        "smtp_password":     get_config("notify_smtp_password",          ""),
        "smtp_from":         get_config("notify_smtp_from",              ""),
        "smtp_to":           get_config("notify_smtp_to",                ""),
        "smtp_tls":          get_config("notify_smtp_tls",               "1") == "1",
        "schedule_enabled":  get_config("notify_schedule_enabled",       "0") == "1",
        "schedule_times":    get_config("notify_schedule_times_per_day", "1"),
        "schedule_start_hour": get_config("notify_schedule_start_hour",  "8"),
        "scope":             get_config("notify_scope",                  "both"),
        "report_filter":     get_config("notify_report_filter",          "offline"),
        "last_sent":         last_sent_fmt,
    }


@app.get("/admin/notifications", response_class=HTMLResponse)
def admin_notifications(request: Request,
                        msg: str = QParam(default=""),
                        err: str = QParam(default="")):
    if not _is_admin(request):
        return RedirectResponse("/", status_code=303)
    return templates.TemplateResponse(request, "admin/notifications.html", {
        "s": _notify_cfg(), "msg": msg, "err": err,
    })


@app.post("/admin/notifications")
def admin_notifications_save(
    request: Request,
    telegram_enabled:    str = Form(default="0"),
    telegram_token:      str = Form(default=""),
    telegram_chat_ids:   str = Form(default=""),
    email_enabled:       str = Form(default="0"),
    smtp_host:           str = Form(default=""),
    smtp_port:           str = Form(default="587"),
    smtp_user:           str = Form(default=""),
    smtp_password:       str = Form(default=""),
    smtp_from:           str = Form(default=""),
    smtp_to:             str = Form(default=""),
    smtp_tls:            str = Form(default="0"),
    schedule_enabled:    str = Form(default="0"),
    schedule_times:      str = Form(default="1"),
    schedule_start_hour: str = Form(default="8"),
    scope:               str = Form(default="both"),
    report_filter:       str = Form(default="offline"),
):
    if not _is_admin(request):
        return RedirectResponse("/admin/notifications", status_code=303)

    updates = {
        "notify_telegram_enabled":      "1" if telegram_enabled  == "1" else "0",
        "notify_telegram_token":         telegram_token.strip(),
        "notify_telegram_chat_ids":      telegram_chat_ids.strip(),
        "notify_email_enabled":          "1" if email_enabled     == "1" else "0",
        "notify_smtp_host":              smtp_host.strip(),
        "notify_smtp_port":              smtp_port.strip() or "587",
        "notify_smtp_user":              smtp_user.strip(),
        "notify_smtp_from":              smtp_from.strip(),
        "notify_smtp_to":                smtp_to.strip(),
        "notify_smtp_tls":               "1" if smtp_tls          == "1" else "0",
        "notify_schedule_enabled":       "1" if schedule_enabled  == "1" else "0",
        "notify_schedule_times_per_day": schedule_times if schedule_times in ("1","2","3","4","6","8","12") else "1",
        "notify_schedule_start_hour":    schedule_start_hour,
        "notify_scope":         scope         if scope          in ("cameras","routers","both")    else "both",
        "notify_report_filter": report_filter if report_filter  in ("offline","all")               else "offline",
    }
    if smtp_password.strip():
        updates["notify_smtp_password"] = smtp_password.strip()

    for k, v in updates.items():
        set_config(k, v)

    return RedirectResponse("/admin/notifications?msg=saved", status_code=303)


@app.post("/admin/notifications/test/{channel}")
async def admin_notifications_test(request: Request, channel: str):
    if not _is_admin(request):
        return JSONResponse({"ok": False, "err": "forbidden"}, status_code=403)

    from notifier import send_telegram, send_email

    if channel == "telegram":
        ok, err = await asyncio.to_thread(
            send_telegram,
            "✅ *NVR Monitor* — тест Telegram уведомлений работает!",
        )
    elif channel == "email":
        ok, err = await asyncio.to_thread(
            send_email,
            "NVR Monitor — тест Email",
            "<div style='font-family:Arial;padding:20px;background:#1e293b;color:#e2e8f0;border-radius:12px'>"
            "<h2 style='color:#818cf8'>NVR Monitor</h2>"
            "<p>✅ Тест Email уведомлений работает!</p></div>",
        )
    else:
        return JSONResponse({"ok": False, "err": "unknown channel"})

    return JSONResponse({"ok": ok, "err": err})


@app.post("/admin/notifications/send")
def admin_notifications_send(request: Request):
    if not _is_admin(request):
        return RedirectResponse("/admin/notifications", status_code=303)

    from notifier import send_report

    now_msk = utcnow() + MSK_OFFSET
    title   = f"Разовый отчёт {now_msk.strftime('%d.%m.%Y %H:%M')}"

    results = send_report(title)
    if not results:
        return RedirectResponse(
            "/admin/notifications?err=" + _url_quote("Нет включённых каналов"), status_code=303
        )

    failed = {ch: e for ch, (ok, e) in results.items() if not ok}
    if failed:
        errs = "; ".join(f"{ch}: {e}" for ch, e in failed.items())
        return RedirectResponse(
            "/admin/notifications?err=" + _url_quote(errs[:200]), status_code=303
        )

    set_config("notify_last_sent", utcnow().isoformat(timespec="seconds"))
    channels = ",".join(results.keys())
    return RedirectResponse(f"/admin/notifications?msg=sent:{channels}", status_code=303)


def _autotrim_settings() -> dict:
    """Read all autotrim config keys in one place."""
    last_run = get_config("autotrim_last_run", "")
    last_run_fmt = ""
    if last_run:
        try:
            last_run_fmt = datetime.fromisoformat(last_run).strftime("%d.%m.%Y %H:%M") + " UTC"
        except ValueError:
            last_run_fmt = last_run
    return {
        "pings_enabled": get_config("autotrim_pings_enabled", "0") == "1",
        "pings_days":    get_config("autotrim_pings_days",    "30"),
        "events_enabled": get_config("autotrim_events_enabled", "0") == "1",
        "events_days":   get_config("autotrim_events_days",   "365"),
        "hour":          get_config("autotrim_hour",          "3"),
        "last_run":      last_run_fmt,
        "last_result":   get_config("autotrim_last_result",   ""),
    }


@app.post("/admin/database/autotrim")
def db_autotrim_save(
    request: Request,
    pings_enabled:  str = Form(default="0"),
    pings_days:     int = Form(default=30),
    events_enabled: str = Form(default="0"),
    events_days:    int = Form(default=365),
    hour:           int = Form(default=3),
):
    if not _is_admin(request):
        return RedirectResponse("/admin/database", status_code=303)

    set_config("autotrim_pings_enabled",  "1" if pings_enabled  == "1" else "0")
    set_config("autotrim_pings_days",     str(max(1, pings_days)))
    set_config("autotrim_events_enabled", "1" if events_enabled == "1" else "0")
    set_config("autotrim_events_days",    str(max(1, events_days)))
    set_config("autotrim_hour",           str(max(0, min(23, hour))))

    return RedirectResponse("/admin/database?msg=autotrim_saved", status_code=303)


# ── Stream ─────────────────────────────────────────────────────────────────────

@app.post("/cameras/{cid}/stream/start")
async def stream_start(cid: int):
    with SessionLocal() as db:
        cam = db.query(Camera).get(cid)
        if not cam:
            return JSONResponse({"error": "not found"}, status_code=404)
        rtsp = _rtsp_url(cam)
    try:
        url = stream_mgr.start(cid, rtsp)
    except FileNotFoundError:
        return JSONResponse({"error": "ffmpeg не установлен на сервере"}, status_code=500)

    manifest_path = STREAM_DIR / str(cid) / "index.m3u8"
    if manifest_path.exists():
        return {"url": url}

    for _ in range(15):
        await asyncio.sleep(1)
        if manifest_path.exists():
            return {"url": url}
        alive, err = stream_mgr.check_alive(cid)
        if not alive:
            return JSONResponse({"error": f"Ошибка подключения: {err}"}, status_code=502)

    stream_mgr.stop(cid)
    return JSONResponse({"error": "Таймаут подключения к камере (15с)"}, status_code=504)


@app.post("/cameras/{cid}/stream/heartbeat")
def stream_heartbeat(cid: int):
    stream_mgr.heartbeat(cid)
    return {"ok": True}


@app.post("/cameras/{cid}/stream/stop")
def stream_stop(cid: int):
    stream_mgr.stop(cid)
    return {"ok": True}
