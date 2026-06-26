import os
import time
from sqlalchemy import create_engine, Column, Integer, String, DateTime, Boolean, ForeignKey, Text
from sqlalchemy.orm import DeclarativeBase, relationship, sessionmaker

from config import DATABASE_URL, utcnow

engine = create_engine(
    DATABASE_URL,
    pool_pre_ping=True,
    pool_size=int(os.getenv("DB_POOL_SIZE", "10")),
    max_overflow=int(os.getenv("DB_MAX_OVERFLOW", "20")),
)

SessionLocal = sessionmaker(bind=engine)


class Base(DeclarativeBase):
    pass


class Branch(Base):
    __tablename__ = "branches"

    id         = Column(Integer, primary_key=True)
    name       = Column(String, nullable=False)
    address    = Column(String, nullable=True)
    created_at = Column(DateTime, default=utcnow)

    cameras  = relationship("Camera", back_populates="branch")
    routers  = relationship("Router", back_populates="branch", cascade="all, delete-orphan")
    contacts = relationship("BranchContact", back_populates="branch",
                            cascade="all, delete-orphan", order_by="BranchContact.id")


class BranchContact(Base):
    __tablename__ = "branch_contacts"

    id        = Column(Integer, primary_key=True)
    branch_id = Column(Integer, ForeignKey("branches.id", ondelete="CASCADE"), nullable=False)
    name      = Column(String, nullable=False)
    telegram  = Column(String, nullable=True)

    branch = relationship("Branch", back_populates="contacts")


class NVRDevice(Base):
    __tablename__ = "nvr_devices"

    id            = Column(Integer, primary_key=True)
    name          = Column(String, unique=True, nullable=False)
    host          = Column(String, nullable=False)
    port          = Column(Integer, default=80)
    rtsp_port     = Column(Integer, default=554)
    user          = Column(String, default="viewer")
    password      = Column(String, nullable=False)
    model         = Column(String, default="hikvision_isapi")
    serial_number = Column(String, nullable=True)
    enabled       = Column(Boolean, default=True)
    use_https     = Column(Boolean, default=False)
    last_seen     = Column(DateTime, nullable=True)

    cameras = relationship("Camera", back_populates="nvr", cascade="all, delete-orphan")


class Router(Base):
    __tablename__ = "routers"

    id          = Column(Integer, primary_key=True)
    branch_id   = Column(Integer, ForeignKey("branches.id", ondelete="SET NULL"), nullable=True)
    ip          = Column(String, nullable=False, unique=True)
    description = Column(String, nullable=True)
    is_online   = Column(Boolean, nullable=True)
    response_ms = Column(Integer, nullable=True)
    last_check  = Column(DateTime, nullable=True)

    branch = relationship("Branch", back_populates="routers")


class Camera(Base):
    __tablename__ = "cameras"

    id              = Column(Integer, primary_key=True)
    nvr_id          = Column(Integer, ForeignKey("nvr_devices.id", ondelete="CASCADE"), nullable=False)
    branch_id       = Column(Integer, ForeignKey("branches.id", ondelete="SET NULL"), nullable=True)
    channel_id      = Column(String, nullable=False)
    name            = Column(String, nullable=False)
    router_ip       = Column(String, nullable=True)
    is_online       = Column(Boolean, default=True)
    detect_result   = Column(String, nullable=True)
    excluded        = Column(Boolean, default=False, nullable=False)
    last_event_time = Column(DateTime, nullable=True)
    last_event_type = Column(String, nullable=True)

    nvr    = relationship("NVRDevice", back_populates="cameras")
    branch = relationship("Branch", back_populates="cameras")
    events = relationship("Event", back_populates="camera", cascade="all, delete-orphan")


class User(Base):
    __tablename__ = "users"

    id       = Column(Integer, primary_key=True)
    username = Column(String, unique=True, nullable=False)
    password = Column(String, nullable=False)  # bcrypt hash
    role     = Column(String, nullable=False, default="viewer")  # "admin" | "viewer"


class Event(Base):
    __tablename__ = "events"

    id          = Column(Integer, primary_key=True)
    camera_id   = Column(Integer, ForeignKey("cameras.id", ondelete="CASCADE"), nullable=False)
    event_type  = Column(String, nullable=False)
    event_time  = Column(DateTime, nullable=False)
    raw_subject = Column(Text, nullable=True)
    created_at  = Column(DateTime, default=utcnow)

    camera = relationship("Camera", back_populates="events")


class RouterPingLog(Base):
    __tablename__ = "router_ping_log"

    id          = Column(Integer, primary_key=True)
    router_id   = Column(Integer, ForeignKey("routers.id", ondelete="CASCADE"), nullable=False)
    checked_at  = Column(DateTime, nullable=False, index=True)
    is_online   = Column(Boolean, nullable=False)
    response_ms = Column(Integer, nullable=True)


class AppConfig(Base):
    __tablename__ = "app_config"

    key   = Column(String, primary_key=True)
    value = Column(String, nullable=True)


_config_cache: dict[str, tuple[str, float]] = {}
_CONFIG_TTL = 30  # seconds


def get_config(key: str, default: str = "") -> str:
    now = time.monotonic()
    cached = _config_cache.get(key)
    if cached and now < cached[1]:
        return cached[0]
    with SessionLocal() as db:
        row = db.get(AppConfig, key)
        value = row.value if (row and row.value is not None) else default
    _config_cache[key] = (value, now + _CONFIG_TTL)
    return value


def set_config(key: str, value: str) -> None:
    _config_cache.pop(key, None)
    with SessionLocal() as db:
        row = db.get(AppConfig, key)
        if row:
            row.value = value
        else:
            db.add(AppConfig(key=key, value=value))
        db.commit()


def init_db():
    Base.metadata.create_all(bind=engine)


def get_db():
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()
