import os
from datetime import datetime, timedelta, timezone

DATABASE_URL = os.environ.get("DATABASE_URL", "sqlite:///./monitor.db")
REDIS_URL    = os.environ.get("REDIS_URL", "redis://localhost:6379/0")

MSK_OFFSET = timedelta(hours=3)


def utcnow() -> datetime:
    """Drop-in replacement for datetime.utcnow() that avoids the Python 3.12 deprecation."""
    return datetime.now(timezone.utc).replace(tzinfo=None)
