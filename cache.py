"""Redis cache + pub/sub helpers (sync). Fails silently when Redis is unavailable."""

import json
import logging

import redis as sync_redis

from config import REDIS_URL

log = logging.getLogger("cache")

_client: sync_redis.Redis | None = None


def _r() -> sync_redis.Redis:
    global _client
    if _client is None:
        _client = sync_redis.from_url(
            REDIS_URL, decode_responses=True, socket_connect_timeout=2
        )
    return _client


def get(key: str):
    try:
        val = _r().get(key)
        return json.loads(val) if val else None
    except Exception as e:
        log.debug("cache.get %s: %s", key, e)
        return None


def set(key: str, value, ttl: int = 30) -> None:
    try:
        _r().setex(key, ttl, json.dumps(value, default=str))
    except Exception as e:
        log.debug("cache.set %s: %s", key, e)


def delete(key: str) -> None:
    try:
        _r().delete(key)
    except Exception as e:
        log.debug("cache.delete %s: %s", key, e)


def publish(channel: str, data: dict) -> None:
    try:
        _r().publish(channel, json.dumps(data, default=str))
    except Exception as e:
        log.debug("cache.publish %s: %s", channel, e)
