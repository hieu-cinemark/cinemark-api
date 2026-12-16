"""Lưu key API của nguồn ngoài vào D1 config (bảng external_api_keys) - cinemark-api đọc key từ đây, .env chỉ là dự phòng.

    python -m scripts.tools.set_external_api_key tmdb <API Read Access Token>
    python -m scripts.tools.set_external_api_key trakt <client id>
    python -m scripts.tools.set_external_api_key trakt ""      # để trống = chưa cấu hình

Chỉ in 4 ký tự cuối của key."""

import asyncio
import sys

from app.core.logging import get_logger
from app.repositories.d1.config.d1_ops import get_external_api_key, set_external_api_key

logger = get_logger(__name__)


async def main(name: str, key: str) -> None:
    """Chạy điểm vào của công cụ dòng lệnh."""
    await set_external_api_key(name, key.strip())
    saved = await get_external_api_key(name) or ""
    logger.info("external_api_key_saved", name=name, configured=bool(saved), last_chars=saved[-4:] if saved else None)


if __name__ == "__main__":
    if len(sys.argv) != 3:
        sys.exit("cách dùng: python -m scripts.tools.set_external_api_key <tên> <key>")
    asyncio.run(main(sys.argv[1], sys.argv[2]))
