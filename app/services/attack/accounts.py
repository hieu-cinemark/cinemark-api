"""Dấu hiệu C: nhóm tài khoản có hành vi giống nhau (docs mục 2.4 C)."""

from __future__ import annotations

from collections import defaultdict
from datetime import datetime, timedelta
from typing import Any

from app.core.time import vn_hour
from app.services.attack.signals import Signal, mask_name

MANY_POSTS, MANY_POSTS_WINDOW = 5, timedelta(hours=24)
PAIR_POSTS, PAIR_GAP, PAIR_JACCARD = 3, timedelta(minutes=10), 0.5
MULTI_CLUSTER = 2
STRONG_ACCOUNTS = 5
MAX_PER_POST = 400  # bài viral nghìn bình luận: chỉ xét chừng này bình luận gần nhất để số cặp không bùng nổ


def _at(row: dict[str, Any]) -> datetime:
    """Đọc thời điểm bình luận (posted_at dạng ISO) thành datetime. Trả về datetime.

    Args:
        row: Một bản ghi nguồn.
    """

    return datetime.fromisoformat(row["posted_at"])


def _many_posts(posts: dict[str, list[datetime]]) -> bool:
    """L1: có cửa sổ 24 giờ chứa >= MANY_POSTS bài khác nhau (lấy lần bình luận đầu tiên ở mỗi bài). Trả về True/False."""
    first_times = sorted(min(times) for times in posts.values())
    window_start = 0

    for index, first_time in enumerate(first_times):
        while first_time - first_times[window_start] > MANY_POSTS_WINDOW:
            window_start += 1

        if index - window_start + 1 >= MANY_POSTS:
            return True

    return False


def _find_pairs(
    by_post: dict[str, list[tuple[datetime, str]]],
    by_account: dict[str, dict[str, list[datetime]]],
) -> list[tuple[str, str]]:
    """L2: cặp tài khoản bình luận cách nhau <= PAIR_GAP dưới cùng một bài, lặp lại ở nhiều bài. Trả về list cặp (a, b)."""
    shared_posts: dict[tuple[str, str], set[str]] = defaultdict(set)

    for post_id, entries in by_post.items():
        entries = sorted(entries)[-MAX_PER_POST:]
        window_start = 0

        for index, (comment_time, account) in enumerate(entries):
            while comment_time - entries[window_start][0] > PAIR_GAP:
                window_start += 1
            for _, other_account in entries[window_start:index]:
                if account != other_account:
                    pair_key = tuple(sorted((account, other_account)))
                    shared_posts[pair_key].add(post_id)

    pairs: list[tuple[str, str]] = []

    for (first, second), posts in shared_posts.items():
        union = set(by_account[first]) | set(by_account[second])

        if len(posts) >= PAIR_POSTS and len(posts) / len(union) >= PAIR_JACCARD:
            pairs.append((first, second))

    return pairs


def _member_infos(
    qualifying: list[str], rules: dict[str, set[str]], items: list[dict[str, Any]]
) -> list[dict[str, Any]]:
    """Thông tin từng thành viên đủ điều kiện: tên đã che, số bài và các luật đã thoả. Trả về list dict."""
    member_infos = []

    for account in qualifying:
        account_posts = set()
        author_name = None
        found_name = False

        for row in items:
            if row["author_id"] != account:
                continue
            account_posts.add(row["post_id"])
            if not found_name:
                author_name = row.get("author_name")
                found_name = True
        member_infos.append(
            {
                "author": mask_name(author_name),
                "posts": len(account_posts),
                "rules": sorted(rules[account]),
            }
        )

    return member_infos


def _evidence_of(items: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Tối đa 10 bình luận sớm nhất của nhóm làm bằng chứng (tên đã che, nội dung cắt 300 ký tự). Trả về list dict."""
    evidence = []

    for row in sorted(items, key=lambda item: item["posted_at"])[:10]:
        evidence.append(
            {
                "comment_id": row["id"],
                "author": mask_name(row.get("author_name")),
                "platform": row.get("platform"),
                "post_url": row.get("post_url"),
                "posted_at": row.get("posted_at"),
                "text": (row.get("message") or "")[:300],
                "likes": row.get("likes") or 0,
            }
        )

    return evidence


def _build_group(members: list[str], rules: dict[str, set[str]], rows: list[dict[str, Any]]) -> dict[str, Any] | None:
    """Dựng thông tin một nhóm tài khoản (số liệu, cửa sổ giờ, thành viên, bằng chứng). Trả về None nếu nhóm có dưới 2
    tài khoản thoả >= 2 luật."""
    qualifying = []

    for account in members:
        if len(rules[account]) >= 2:
            qualifying.append(account)

    if len(qualifying) < 2:
        return None

    qualifying_set = set(qualifying)
    items = []

    for row in rows:
        if row["author_id"] in qualifying_set:
            items.append(row)
    times = sorted(_at(row) for row in items)

    post_ids = set()
    platforms = set()

    for row in items:
        post_ids.add(row["post_id"])
        platforms.add(row.get("platform") or "")
    platforms.discard("")

    rule_counts = {}

    for rule_name in ("many_posts", "pair", "multi_cluster"):
        count = 0

        for account in qualifying:
            if rule_name in rules[account]:
                count += 1
        rule_counts[rule_name] = count

    member_infos = _member_infos(qualifying, rules, items)
    evidence = _evidence_of(items)

    return {
        "accounts": len(members),
        "qualifying": len(qualifying),
        "posts": len(post_ids),
        "comments": len(items),
        "platforms": sorted(platforms),
        "window": (vn_hour(times[0]), vn_hour(times[-1] + timedelta(hours=1))),
        "rules": rule_counts,
        "members": member_infos[:20],
        "evidence": evidence,
    }


def _clusters_of_accounts(rows: list[dict[str, Any]], clusters: list[dict[str, Any]]) -> dict[str, set[int]]:
    """L3: với mỗi tài khoản, tập chỉ số các cụm của dấu hiệu B mà bình luận của họ có mặt. Trả về dict tài khoản -> set."""
    author_of = {}

    for row in rows:
        author_of[row["id"]] = row["author_id"]
    clusters_of: dict[str, set[int]] = defaultdict(set)

    for index, cluster in enumerate(clusters):
        for comment_id in cluster.get("member_ids", []):
            if comment_id in author_of:
                clusters_of[author_of[comment_id]].add(index)

    return clusters_of


def _union_accounts(
    accounts: list[str],
    pairs: list[tuple[str, str]],
    clusters_of: dict[str, set[int]],
    rules: dict[str, set[str]],
    cluster_count: int,
) -> dict[str, list[str]]:
    """Ghép nhóm bằng union-find: nối hai tài khoản khi là một cặp L2, hoặc cùng một cụm B và cả hai thoả L3. Trả về dict
    gốc nhóm -> danh sách tài khoản của nhóm."""
    parent = {account: account for account in accounts}

    def find(account: str) -> str:
        """Tìm gốc nhóm của tài khoản (có nén đường đi). Trả về id tài khoản gốc.

        Args:
            account: Tài khoản dùng cho thao tác.
        """

        while parent[account] != account:
            parent[account] = parent[parent[account]]
            account = parent[account]

        return account

    for first, second in pairs:
        parent[find(first)] = find(second)

    for index in range(cluster_count):
        members = []

        for account, seen_clusters in clusters_of.items():
            if index in seen_clusters and "multi_cluster" in rules[account]:
                members.append(account)

        for other in members[1:]:
            parent[find(other)] = find(members[0])

    groups: dict[str, list[str]] = defaultdict(list)

    for account in accounts:
        groups[find(account)].append(account)

    return groups


def account_groups(rows: list[dict[str, Any]], clusters: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """rows: bình luận chê như data.load_negative_comments. clusters: kết quả similar_clusters (có "member_ids").
    Trả về list nhóm tài khoản phối hợp, nhóm có nhiều tài khoản thoả luật nhất đứng đầu."""
    valid_rows = []

    for row in rows:
        if row.get("author_id") and row.get("posted_at"):
            valid_rows.append(row)
    rows = valid_rows

    by_account: dict[str, dict[str, list[datetime]]] = defaultdict(lambda: defaultdict(list))
    by_post: dict[str, list[tuple[datetime, str]]] = defaultdict(list)

    for row in rows:
        by_account[row["author_id"]][row["post_id"]].append(_at(row))
        by_post[row["post_id"]].append((_at(row), row["author_id"]))

    rules: dict[str, set[str]] = defaultdict(set)  # tài khoản -> luật đã thoả

    for account, posts in by_account.items():
        if _many_posts(posts):
            rules[account].add("many_posts")

    pairs = _find_pairs(by_post, by_account)

    for first, second in pairs:
        rules[first].add("pair")
        rules[second].add("pair")

    clusters_of = _clusters_of_accounts(rows, clusters)

    for account, seen_clusters in clusters_of.items():
        if len(seen_clusters) >= MULTI_CLUSTER:
            rules[account].add("multi_cluster")

    groups = _union_accounts(list(by_account), pairs, clusters_of, rules, len(clusters))

    result = []

    for members in groups.values():
        group = _build_group(members, rules, rows)

        if group is not None:
            result.append(group)

    return sorted(result, key=lambda group: -group["qualifying"])


def account_signal(rows: list[dict[str, Any]], clusters: list[dict[str, Any]]) -> Signal:
    """Dấu hiệu C: tín hiệu "accounts" dựa trên nhóm tài khoản lớn nhất. Trả về Signal (fired=False nếu không có nhóm)."""
    groups = account_groups(rows, clusters)

    if not groups:
        return Signal(key="accounts", fired=False, strong=False, score=0.0)
    top = groups[0]
    top_groups = []

    for group in groups[:5]:
        top_groups.append({key: value for key, value in group.items() if key != "evidence"})

    return Signal(
        key="accounts",
        fired=True,
        strong=top["qualifying"] >= STRONG_ACCOUNTS,
        score=float(top["qualifying"]),
        window=top["window"],
        evidence=top["evidence"],
        detail={"groups": top_groups},
    )
