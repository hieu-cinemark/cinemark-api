"""Đối chiếu trực tiếp kết quả Python và Worker trên cùng dữ liệu đầu vào."""

import json
import shutil
import subprocess
from dataclasses import asdict

import pytest

from app.domain.rollup.helper import parse_ms
from app.domain.rollup.post_rollup_core import build_rollup_rows
from tests.support.paths import WORKSPACE_ROOT


def test_worker_and_scheduler_rollup_agree():
    """Kiểm tra mốc cuối ngày Việt Nam, số liệu trống và hai nhóm tác giả."""
    core = WORKSPACE_ROOT / "cinemark/apps/api/src/services/rollup/postRollupCore.ts"
    node = shutil.which("node")
    if not node or not core.is_file():
        pytest.skip("Cần Node và repo cinemark để đối chiếu trực tiếp")
    if int(subprocess.check_output([node, "-p", "process.versions.node.split('.')[0]"])) < 22:
        pytest.skip("Cần Node hỗ trợ chạy TypeScript")
    post = {
        "id": "a",
        "movie_id": "m",
        "platform": "tiktok",
        "organic": True,
        "scraped_at": "2026-10-10T05:00:00.000Z",
        "replies": 3,
        "shares": 2,
        "views": 100,
    }
    posts = [post, dict(post, id="b", organic=False, views=None), dict(post, id="c", shares=None)]
    snapshots = [
        {"post_id": "a", "recorded_at": "2026-10-10T16:59:59.999Z", "replies": 1, "shares": 0, "views": 20},
        {"post_id": "a", "recorded_at": "2026-10-10T17:00:00.000Z", "replies": 2, "shares": 1, "views": 40},
    ]
    args = ["2026-10-10", posts, snapshots, parse_ms("2026-10-13T12:00:00+07:00")]
    script = """
        import { buildRollupRows } from './postRollupCore.ts';
        console.log(JSON.stringify(buildRollupRows(...JSON.parse(process.argv[1]))));
    """
    result = subprocess.check_output(
        [node, "--experimental-strip-types", "--input-type=module", "-e", script, json.dumps(args)],
        cwd=core.parent,
        timeout=15,
    )
    actual = [asdict(row) for row in build_rollup_rows(*args)]

    def key(row):
        return row["organic"], row["seen_age"]

    assert sorted(actual, key=key) == sorted(json.loads(result), key=key)
