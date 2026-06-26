"""Session-based auth using Redis. Two roles: admin / viewer."""

import json
import logging
import secrets

import bcrypt as _bcrypt
from starlette.middleware.base import BaseHTTPMiddleware
from starlette.requests import Request
from starlette.responses import RedirectResponse

import cache

log = logging.getLogger("auth")

SESSION_COOKIE = "session"
SESSION_TTL    = 86400  # 24 h

# Paths that don't require authentication
_PUBLIC = ("/login",)
_PUBLIC_PREFIXES = ("/streams/",)


def hash_password(password: str) -> str:
    return _bcrypt.hashpw(password.encode(), _bcrypt.gensalt()).decode()


def verify_password(plain: str, hashed: str) -> bool:
    return _bcrypt.checkpw(plain.encode(), hashed.encode())


def create_session(user_id: int, username: str, role: str) -> str:
    token = secrets.token_urlsafe(32)
    cache._r().setex(
        f"session:{token}",
        SESSION_TTL,
        json.dumps({"user_id": user_id, "username": username, "role": role}),
    )
    return token


def get_session(token: str) -> dict | None:
    try:
        data = cache._r().get(f"session:{token}")
        return json.loads(data) if data else None
    except Exception as e:
        log.warning("get_session error: %s", e)
        return None


def delete_session(token: str) -> None:
    try:
        cache._r().delete(f"session:{token}")
    except Exception:
        pass


class AuthMiddleware(BaseHTTPMiddleware):
    async def dispatch(self, request: Request, call_next):
        path = request.url.path

        # Allow public paths
        if path in _PUBLIC or any(path.startswith(p) for p in _PUBLIC_PREFIXES):
            return await call_next(request)

        token   = request.cookies.get(SESSION_COOKIE)
        session = get_session(token) if token else None

        if session is None:
            return RedirectResponse("/login", status_code=303)

        request.state.user = session
        return await call_next(request)
