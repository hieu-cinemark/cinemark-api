"""Đường dẫn dùng chung cho kiểm tra mã nguồn và hợp đồng liên repo."""

from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
WORKSPACE_ROOT = REPO_ROOT.parent
