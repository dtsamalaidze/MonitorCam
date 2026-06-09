import os

DATABASE_URL = os.environ.get("DATABASE_URL", "sqlite:///./monitor.db")
REDIS_URL    = os.environ.get("REDIS_URL", "redis://localhost:6379/0")
