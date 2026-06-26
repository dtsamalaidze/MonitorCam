"""Send notifications via Telegram and/or Email."""

import logging
import smtplib
from datetime import datetime
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText

import requests

from config import MSK_OFFSET, utcnow
from database import SessionLocal, Camera, Router, get_config

log = logging.getLogger("notifier")
# Suppress urllib3 debug output to prevent Telegram token appearing in log files
logging.getLogger("urllib3").setLevel(logging.WARNING)


def _now_msk() -> datetime:
    return utcnow() + MSK_OFFSET


# ── Report data ───────────────────────────────────────────────────────────────

def build_report_data() -> dict:
    scope   = get_config("notify_scope",         "both")
    filter_ = get_config("notify_report_filter", "offline")

    db = SessionLocal()
    try:
        result = {}
        if scope in ("cameras", "both"):
            all_cams = db.query(Camera).filter(Camera.excluded == False).all()
            offline  = [c for c in all_cams if not c.is_online]
            result["cameras"] = {
                "total":   len(all_cams),
                "online":  len(all_cams) - len(offline),
                "offline": len(offline),
                "items":   offline if filter_ == "offline" else all_cams,
                "filter":  filter_,
            }
        if scope in ("routers", "both"):
            all_rtrs = db.query(Router).filter(Router.branch_id.isnot(None)).all()
            offline  = [r for r in all_rtrs if r.is_online is False]
            result["routers"] = {
                "total":   len(all_rtrs),
                "online":  sum(1 for r in all_rtrs if r.is_online is True),
                "offline": len(offline),
                "items":   offline if filter_ == "offline" else all_rtrs,
                "filter":  filter_,
            }
        return result
    finally:
        db.close()


# ── Formatters ────────────────────────────────────────────────────────────────

def _fmt_telegram(data: dict, title: str) -> str:
    ts    = _now_msk().strftime("%d.%m.%Y %H:%M")
    lines = [f"📊 *NVR Monitor — {title}*", f"🕐 {ts} MSK", ""]

    if "cameras" in data:
        d = data["cameras"]
        lines.append(f"📷 Камеры: ✅ {d['online']} / ❌ {d['offline']} / всего {d['total']}")
        if d["items"]:
            lbl = "Оффлайн камеры" if d["filter"] == "offline" else "Камеры"
            lines.append(f"\n*{lbl}:*")
            for c in d["items"][:30]:
                icon = "🔴" if not c.is_online else "🟢"
                lines.append(f"  {icon} {c.name}")
            if len(d["items"]) > 30:
                lines.append(f"  _...ещё {len(d['items']) - 30}_")

    if "routers" in data:
        d = data["routers"]
        lines.append(f"🌐 Роутеры: ✅ {d['online']} / ❌ {d['offline']} / всего {d['total']}")
        if d["items"]:
            lbl = "Оффлайн роутеры" if d["filter"] == "offline" else "Роутеры"
            lines.append(f"\n*{lbl}:*")
            for r in d["items"][:30]:
                icon = "🔴" if r.is_online is False else "🟢"
                desc = f" — {r.description}" if r.description else ""
                lines.append(f"  {icon} `{r.ip}`{desc}")
            if len(d["items"]) > 30:
                lines.append(f"  _...ещё {len(d['items']) - 30}_")

    return "\n".join(lines)


def _fmt_html(data: dict, title: str) -> str:
    ts = _now_msk().strftime("%d.%m.%Y %H:%M")

    def cam_section(d):
        lbl = "оффлайн камеры" if d["filter"] == "offline" else "камеры"
        rows = f"""
        <tr><td colspan="2" style="padding:14px 0 6px;font-size:13px;font-weight:700;color:#818cf8">📷 Камеры</td></tr>
        <tr><td style="padding:3px 16px 3px 0;color:#94a3b8;font-size:12px">Всего</td>
            <td style="color:#e2e8f0;font-size:12px">{d['total']}</td></tr>
        <tr><td style="padding:3px 16px 3px 0;color:#94a3b8;font-size:12px">Онлайн</td>
            <td style="color:#34d399;font-size:12px">✅ {d['online']}</td></tr>
        <tr><td style="padding:3px 16px 3px 0;color:#94a3b8;font-size:12px">Оффлайн</td>
            <td style="color:#f87171;font-size:12px">❌ {d['offline']}</td></tr>"""
        if d["items"]:
            rows += f'<tr><td colspan="2" style="padding:10px 0 4px;color:#64748b;font-size:10px;text-transform:uppercase;letter-spacing:.05em">Список ({lbl}):</td></tr>'
            for c in d["items"][:50]:
                icon = "🔴" if not c.is_online else "🟢"
                rows += f'<tr><td colspan="2" style="padding:2px 0;color:#cbd5e1;font-size:12px">{icon} {c.name}</td></tr>'
            if len(d["items"]) > 50:
                rows += f'<tr><td colspan="2" style="color:#475569;font-size:11px">...ещё {len(d["items"])-50}</td></tr>'
        return rows

    def rtr_section(d):
        lbl = "оффлайн роутеры" if d["filter"] == "offline" else "роутеры"
        rows = f"""
        <tr><td colspan="2" style="padding:14px 0 6px;font-size:13px;font-weight:700;color:#818cf8">🌐 Роутеры</td></tr>
        <tr><td style="padding:3px 16px 3px 0;color:#94a3b8;font-size:12px">Всего</td>
            <td style="color:#e2e8f0;font-size:12px">{d['total']}</td></tr>
        <tr><td style="padding:3px 16px 3px 0;color:#94a3b8;font-size:12px">Онлайн</td>
            <td style="color:#34d399;font-size:12px">✅ {d['online']}</td></tr>
        <tr><td style="padding:3px 16px 3px 0;color:#94a3b8;font-size:12px">Оффлайн</td>
            <td style="color:#f87171;font-size:12px">❌ {d['offline']}</td></tr>"""
        if d["items"]:
            rows += f'<tr><td colspan="2" style="padding:10px 0 4px;color:#64748b;font-size:10px;text-transform:uppercase;letter-spacing:.05em">Список ({lbl}):</td></tr>'
            for r in d["items"][:50]:
                icon = "🔴" if r.is_online is False else "🟢"
                desc = f" — {r.description}" if r.description else ""
                rows += f'<tr><td colspan="2" style="padding:2px 0;color:#cbd5e1;font-size:12px;font-family:monospace">{icon} {r.ip}{desc}</td></tr>'
            if len(d["items"]) > 50:
                rows += f'<tr><td colspan="2" style="color:#475569;font-size:11px">...ещё {len(d["items"])-50}</td></tr>'
        return rows

    sections = ""
    if "cameras" in data:
        sections += cam_section(data["cameras"])
    if "routers" in data:
        sections += rtr_section(data["routers"])

    return f"""<!DOCTYPE html>
<html><body style="margin:0;padding:24px;background:#0f172a;font-family:-apple-system,Arial,sans-serif">
<div style="max-width:560px;margin:0 auto;background:#1e293b;border-radius:14px;padding:28px;border:1px solid #334155">
  <h2 style="margin:0 0 4px;color:#818cf8;font-size:18px">📊 NVR Monitor</h2>
  <p style="margin:0 0 20px;color:#475569;font-size:12px">{title} · {ts} MSK</p>
  <table style="width:100%;border-collapse:collapse">{sections}</table>
  <p style="margin:24px 0 0;color:#334155;font-size:10px;border-top:1px solid #334155;padding-top:12px">
    Автоматическое уведомление NVR Monitor
  </p>
</div></body></html>"""


# ── Senders ───────────────────────────────────────────────────────────────────

def send_telegram(text: str) -> tuple[bool, str]:
    token        = get_config("notify_telegram_token",    "")
    chat_ids_str = get_config("notify_telegram_chat_ids", "")
    if not token or not chat_ids_str.strip():
        return False, "Токен или Chat ID не настроены"

    errors: list[str] = []
    url = f"https://api.telegram.org/bot{token}/sendMessage"
    for chat_id in [c.strip() for c in chat_ids_str.split(",") if c.strip()]:
        try:
            r = requests.post(
                url,
                json={"chat_id": chat_id, "text": text, "parse_mode": "Markdown"},
                timeout=10,
            )
            if not r.ok:
                err = r.json().get("description", r.text)
                log.error("Telegram error chat=%s: %s", chat_id, err)
                errors.append(err)
        except Exception as e:
            log.error("Telegram exception: %s", e)
            errors.append(str(e))
    # All recipients attempted — report first error if any failed
    return (False, errors[0]) if errors else (True, "")


def send_email(subject: str, html: str) -> tuple[bool, str]:
    host      = get_config("notify_smtp_host",     "")
    port      = int(get_config("notify_smtp_port", "587"))
    user      = get_config("notify_smtp_user",     "")
    password  = get_config("notify_smtp_password", "")
    from_addr = get_config("notify_smtp_from",     user)
    to_str    = get_config("notify_smtp_to",       "")
    use_tls   = get_config("notify_smtp_tls",      "1") == "1"

    if not host or not to_str:
        return False, "SMTP хост или адрес получателя не настроены"

    to_addrs = [a.strip() for a in to_str.split(",") if a.strip()]
    msg = MIMEMultipart("alternative")
    msg["Subject"] = subject
    msg["From"]    = from_addr
    msg["To"]      = ", ".join(to_addrs)
    msg.attach(MIMEText(html, "html"))

    srv = None
    try:
        if use_tls:
            # STARTTLS: plain TCP connection upgraded to TLS (port 587)
            srv = smtplib.SMTP(host, port, timeout=15)
            srv.starttls()
        else:
            # Implicit SSL: TLS from the start (port 465)
            srv = smtplib.SMTP_SSL(host, port, timeout=15)
        if user:
            srv.login(user, password)
        srv.sendmail(from_addr, to_addrs, msg.as_string())
        return True, ""
    except Exception as e:
        log.error("SMTP error: %s", e)
        return False, str(e)
    finally:
        if srv:
            try:
                srv.quit()
            except Exception:
                pass


# ── Public API ────────────────────────────────────────────────────────────────

def send_report(title: str = "Отчёт") -> dict[str, tuple[bool, str]]:
    """Send report to all enabled channels. Returns {channel: (ok, err_msg)}."""
    data    = build_report_data()
    results: dict[str, tuple[bool, str]] = {}

    if get_config("notify_telegram_enabled", "0") == "1":
        results["telegram"] = send_telegram(_fmt_telegram(data, title))

    if get_config("notify_email_enabled", "0") == "1":
        results["email"] = send_email(
            f"NVR Monitor — {title}",
            _fmt_html(data, title),
        )

    return results
