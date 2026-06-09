# MonitorCam — NVR Monitoring System

Web-dashboard for monitoring IP cameras (Hikvision ISAPI), routers, and branches.  
Built with FastAPI, PostgreSQL, Celery, Redis, and nginx — all running in Docker Compose.

## Features

- **Dashboard** — real-time camera and router online/offline status with charts
- **Cameras** — per-NVR channel list with online state and last event
- **Branches** — branch directory with contact persons (name + Telegram)
- **Routers** — ICMP ping monitoring with response-time history
- **Notifications** — scheduled Telegram and Email reports (configurable schedule)
- **Database maintenance** — table stats, data trimming, auto-trim via Celery beat
- **Users** — admin / viewer roles

## Stack

| Layer | Technology |
|---|---|
| Web framework | FastAPI + Jinja2 |
| Database | PostgreSQL 16 |
| Task queue | Celery + Redis |
| Scheduler | Celery beat |
| Frontend | Tailwind CSS + Alpine.js + Chart.js |
| Reverse proxy | nginx |
| Container | Docker Compose |

## Quick start

```bash
cp .env.example .env        # edit credentials if needed
docker compose up -d
```

Open **http://localhost:8080** — default credentials from `.env` (`ADMIN_USERNAME` / `ADMIN_PASSWORD`).

## Environment variables (`.env`)

```
POSTGRES_DB=monitorcam
POSTGRES_USER=monitor
POSTGRES_PASSWORD=monitor123

ADMIN_USERNAME=admin
ADMIN_PASSWORD=admin

TZ=Europe/Moscow
```

## Project structure

```
main.py            — FastAPI app, all HTTP routes
tasks.py           — Celery tasks (NVR poll, branch check, auto-trim, scheduled report)
database.py        — SQLAlchemy models and helpers
notifier.py        — Telegram and Email notification engine
nvr_poller.py      — Hikvision ISAPI poller
branch_poller.py   — Router ICMP ping checker
auth.py            — Session-based auth middleware
templates/         — Jinja2 HTML templates
static/            — CSS, JS, icons
nginx/             — nginx config
```
