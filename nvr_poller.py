"""ISAPI polling — NVR configs loaded from DB."""

import logging
import re
import xml.etree.ElementTree as ET
from collections import defaultdict
from datetime import datetime

import requests
from requests.auth import HTTPDigestAuth

import cache
from database import SessionLocal, NVRDevice, Camera, Event

log = logging.getLogger("nvr_poller")

EVENT_LOST    = "Video Signal Lost"
EVENT_RECOVER = "Video Signal Recover"

DETECT_LABELS = {
    "connect":                      "Подключено",
    "netUnreachable":               "Сеть недоступна",
    "accessFroDeviceStreamFailure": "Ошибка потока",
    "deviceOffline":                "Устройство выключено",
    "connecting":                   "Подключение…",
}


def _url(nvr: NVRDevice, path: str) -> str:
    return f"http://{nvr.host}:{nvr.port}{path}"


def _get(nvr: NVRDevice, path: str, timeout: int = 10) -> ET.Element:
    resp = requests.get(_url(nvr, path), auth=HTTPDigestAuth(nvr.user, nvr.password), timeout=timeout)
    resp.raise_for_status()
    return ET.fromstring(resp.content)


def _ns(root: ET.Element) -> dict:
    m = re.match(r"\{(.+)\}", root.tag)
    return {"h": m.group(1)} if m else {}


def _text(el: ET.Element, tag: str, ns: dict) -> str:
    return el.findtext(f"h:{tag}", namespaces=ns) or ""


def _fetch_channel_info(nvr: NVRDevice) -> dict[str, dict]:
    try:
        root = _get(nvr, "/ISAPI/ContentMgmt/InputProxy/channels")
    except Exception as e:
        log.warning("[%s] Cannot fetch channel info: %s", nvr.name, e)
        return {}
    ns = _ns(root)
    result = {}
    for ch in root.findall("h:InputProxyChannel", ns):
        cid  = _text(ch, "id", ns)
        name = _text(ch, "name", ns) or f"Camera {cid}"
        ip   = ch.findtext(".//h:ipAddress", namespaces=ns) or ""
        if cid:
            result[f"D{cid}"] = {"name": name, "router_ip": ip}
    return result


def _fetch_channel_status(nvr: NVRDevice) -> dict[str, dict]:
    root = _get(nvr, "/ISAPI/ContentMgmt/InputProxy/channels/status")
    ns = _ns(root)
    result = {}
    for ch in root.findall("h:InputProxyChannelStatus", ns):
        cid    = _text(ch, "id", ns)
        online = _text(ch, "online", ns).lower() == "true"
        detect = _text(ch, "chanDetectResult", ns)
        if cid:
            result[f"D{cid}"] = {"online": online, "detect": detect}
    return result


def poll_nvr():
    db = SessionLocal()
    try:
        nvrs = db.query(NVRDevice).filter_by(enabled=True).all()
    finally:
        db.close()

    for nvr in nvrs:
        try:
            _poll_one(nvr)
        except Exception:
            log.exception("[%s] Poll failed", nvr.name)


def _poll_one(nvr: NVRDevice):
    status_map = _fetch_channel_status(nvr)
    if not status_map:
        log.warning("[%s] Empty status", nvr.name)
        return
    info_map = _fetch_channel_info(nvr)

    now = datetime.utcnow()
    db  = SessionLocal()
    try:
        db.merge(nvr)
        nvr_db = db.query(NVRDevice).get(nvr.id)
        nvr_db.last_seen = now

        for channel_id, st in status_map.items():
            info      = info_map.get(channel_id, {})
            name      = info.get("name") or channel_id
            router_ip = info.get("router_ip") or ""
            is_online = st["online"]
            detect    = st["detect"]

            cam = db.query(Camera).filter_by(nvr_id=nvr.id, channel_id=channel_id).first()
            if not cam:
                cam = Camera(
                    nvr_id=nvr.id,
                    channel_id=channel_id,
                    name=name,
                    router_ip=router_ip,
                    is_online=is_online,
                    detect_result=detect,
                    last_event_time=now,
                    last_event_type=EVENT_RECOVER if is_online else EVENT_LOST,
                )
                db.add(cam)
                db.flush()
                continue

            if name and cam.name != name:
                cam.name = name
            cam.router_ip    = router_ip
            cam.detect_result = detect

            if cam.is_online != is_online:
                event_type = EVENT_RECOVER if is_online else EVENT_LOST
                db.add(Event(camera_id=cam.id, event_type=event_type,
                             event_time=now, raw_subject=f"ISAPI:{detect}"))
                cam.is_online       = is_online
                cam.last_event_time = now
                cam.last_event_type = event_type
                cache.publish("camera_events", {
                    "type":        "camera_status",
                    "event":       event_type,
                    "camera_id":   cam.id,
                    "camera_name": cam.name,
                    "nvr":         nvr.name,
                    "channel_id":  channel_id,
                })
                log.info("[%s] %s %s (%s)", nvr.name, event_type, channel_id, name)

        # Remove cameras that no longer exist on this NVR
        existing = db.query(Camera).filter_by(nvr_id=nvr.id).all()
        removed = 0
        for cam in existing:
            if cam.channel_id not in status_map:
                log.info("[%s] Removing deleted camera %s (%s)", nvr.name, cam.channel_id, cam.name)
                db.delete(cam)
                removed += 1

        db.commit()
        online = sum(1 for s in status_map.values() if s["online"])
        log.info("[%s] %d/%d online, removed %d stale cameras", nvr.name, online, len(status_map), removed)

    except Exception:
        db.rollback()
        raise
    finally:
        db.close()
