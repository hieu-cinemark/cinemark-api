"""Khoá dùng chung - thay các cờ `_running` / `asyncio.Lock` / `redis.set(nx=True)` viết tay rải rác.

- `single_flight(name)`: khoá TRONG TIẾN TRÌNH ("lượt trước cùng tên chưa xong thì bỏ qua lượt này"). Không chặn nhau giữa hai tiến trình.
- `redis_lock(key, ttl)`: khoá LIÊN TIẾN TRÌNH qua Redis (SET NX EX + token ngẫu nhiên); nhả bằng so token nên khoá đã hết hạn và
  bị người khác giành thì không bị xoá nhầm.

Hai khoá độc lập nhau: việc cần cả hai (cùng một job chạy ở nhiều tiến trình) thì lồng cả hai.
"""

from __future__ import annotations

import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from app.clients.databases.redis import get_redis_client

# Tên các việc đang chạy ở tiến trình này.
_running: set[str] = set()

# Nhả khoá chỉ khi token còn khớp (nguyên tử): khoá hết hạn rồi bị người khác giành thì để yên.
_RELEASE_SCRIPT = "if redis.call('get', KEYS[1]) == ARGV[1] then return redis.call('del', KEYS[1]) else return 0 end"


def is_running(name: str) -> bool:
    """Việc `name` đang chạy ở tiến trình này (đã vào single_flight / try_enter mà chưa thoát)."""

    return name in _running


def try_enter(name: str) -> bool:
    """Chiếm cờ `name`: True khi lượt này giành được, False khi lượt khác cùng tên còn chạy. Đồng bộ nên dùng được ngay trước
    `spawn(...)` (không có khoảng hở giữa kiểm tra và đặt cờ); bên giành được PHẢI gọi `leave(name)` khi xong."""

    if name in _running:
        return False
    _running.add(name)

    return True


def leave(name: str) -> None:
    """Nhả cờ `name` đã chiếm bằng try_enter."""

    _running.discard(name)


@asynccontextmanager
async def single_flight(name: str) -> AsyncIterator[bool]:
    """`async with single_flight("job") as acquired:` - acquired False nghĩa là lượt khác cùng tên còn chạy (bên gọi bỏ qua).
    Cờ luôn được nhả khi thoát, kể cả khi có lỗi."""

    acquired = try_enter(name)

    try:
        yield acquired
    finally:
        if acquired:
            leave(name)


async def acquire_redis_lock(key: str, ttl_seconds: float, *, value: str | None = None) -> str | None:
    """SET key NX EX ttl: trả token (giá trị đã ghi) khi giành được, None khi khoá đang có người giữ. `value` mặc định là
    token ngẫu nhiên; truyền giá trị cố định khi nơi khác đọc khoá (vd. "1"). Lỗi Redis được ném lên cho bên gọi quyết định
    (chạy không khoá hay bỏ lượt)."""

    token = value if value is not None else uuid.uuid4().hex
    taken = await get_redis_client().set(key, token, nx=True, ex=max(1, int(ttl_seconds)))

    if not taken:
        return None

    return token


async def release_redis_lock(key: str, token: str) -> bool:
    """Nhả khoá đã giành bằng acquire_redis_lock: chỉ xoá khi khoá còn đúng `token`. True khi đã xoá."""

    deleted = await get_redis_client().eval(_RELEASE_SCRIPT, 1, key, token)

    return bool(deleted)


@asynccontextmanager
async def redis_lock(key: str, ttl_seconds: float, *, value: str | None = None) -> AsyncIterator[bool]:
    """`async with redis_lock(key, ttl) as acquired:` - acquired False khi khoá đang có người giữ (bên gọi bỏ qua / báo bận).
    Khoá được nhả khi thoát (so token), tự hết hạn sau `ttl_seconds` nếu tiến trình chết giữa chừng."""

    token = await acquire_redis_lock(key, ttl_seconds, value=value)

    try:
        yield token is not None
    finally:
        if token is not None:
            await release_redis_lock(key, token)
