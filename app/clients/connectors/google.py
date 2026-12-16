"""Google miễn phí, không key, không trình duyệt (13/11/2026): News RSS, giải link bài gốc, gợi ý tìm kiếm, Trends.

Cách gọi lấy từ omkarcloud/google-scraper (MIT, https://github.com/omkarcloud/google-scraper - news.py, autocomplete.py,
trends.py), viết lại bằng httpx async. Trang kết quả Google Search (SERP) cần trình duyệt + giải captcha nên vẫn đi SerpApi
(app/services/press/google_news.search_web).

- news_search: news.google.com/rss/search - tối đa ~100 bài, toán tử trong q: when:7d, site:, after:/before:.
- resolve_news_link: link RSS là news.google.com/rss/articles/<id>; trang đó có chữ ký data-n-a-sg/ts, gửi kèm id qua
  batchexecute rpc Fbv4je (garturlreq) để lấy URL bài gốc - news_articles.enrich cần URL gốc để đọc nội dung.
- autocomplete: www.google.com/complete/search?client=chrome - JSON [q, [gợi ý...], ...].
- trending: trends.google.com/trending/rss?geo=VN.
- interest_over_time / related_queries: /trends/api/explore -> widget (request + token) -> /trends/api/widgetdata/*.
  /trends/api trả 429 tới khi phiên có cookie NID mà trang /trends/explore đặt - gặp 429 thì mở trang đó rồi thử lại.
"""

from __future__ import annotations

import asyncio
import json
import re
from datetime import UTC
from email.utils import parsedate_to_datetime
from typing import Any
from xml.etree import ElementTree

import httpx

from app.core.errors import UpstreamError

NEWS_SITE = "https://news.google.com"
TRENDS_SITE = "https://trends.google.com"
TIMEOUT_SECONDS = 20.0
HEADERS = {
    "user-agent": (
        "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/142.0.0.0 Safari/537.36"
    ),
    "accept-language": "vi-VN,vi;q=0.9,en-US;q=0.8,en;q=0.7",
}
_ARTICLE_ID_RE = re.compile(r"/(?:rss/)?articles/([A-Za-z0-9_\-]+)")
_SIG_RE = re.compile(r'data-n-a-sg="([^"]+)"[^>]*data-n-a-ts="([^"]+)"|data-n-a-ts="([^"]+)"[^>]*data-n-a-sg="([^"]+)"')
_TRENDS_NS = "{https://trends.google.com/trending/rss}"
_XSSI = ")]}'"


class GoogleBlocked(UpstreamError):
    """403/429: Google đang chặn IP này."""


def _client() -> httpx.AsyncClient:
    """Tạo client httpx async với header/timeout chuẩn của module. Trả về httpx.AsyncClient (chỗ gọi tự đóng)."""

    return httpx.AsyncClient(headers=HEADERS, timeout=TIMEOUT_SECONDS, follow_redirects=True)


def _check(response: httpx.Response, label: str) -> None:
    """Kiểm tra mã HTTP của phản hồi: 403/429 raise GoogleBlocked, mã khác 200 raise UpstreamError. Không trả gì."""

    if response.status_code in (403, 429):
        raise GoogleBlocked(
            f"Google blocked the request ({response.status_code}) at {label}",
            error_code="google_blocked",
            params={"status": response.status_code, "label": label},
        )

    if response.status_code != 200:
        raise UpstreamError(
            f"Google returned HTTP {response.status_code} at {label}",
            error_code="google_http_status",
            params={"status": response.status_code, "label": label},
        )


def _strip_xssi(text: str) -> str:
    """Bỏ tiền tố chống XSSI: ")]}'" (explore, batchexecute) hoặc ")]}'," (widgetdata). Trả về chuỗi đã bỏ tiền tố.

    Args:
        text: Văn bản đầu vào.
    """

    if not text.startswith(_XSSI):
        return text

    return text[len(_XSSI) :].lstrip().removeprefix(",").lstrip()


def _iso(pubdate: str | None) -> str | None:
    """Đổi ngày kiểu RSS (RFC 2822) sang chuỗi ISO UTC. Trả về None khi trống hoặc sai định dạng."""

    if not pubdate:
        return None

    try:
        return parsedate_to_datetime(pubdate).astimezone(UTC).isoformat()
    except TypeError, ValueError:
        return None


def _split_title(title: str) -> tuple[str, str | None]:
    """'Tiêu đề - Báo' -> ('Tiêu đề', 'Báo'). Không tách được thì trả (tiêu đề đã cắt khoảng trắng, None).

    Args:
        title: Tiêu đề của mục đang xử lý.
    """
    head, sep, source = (title or "").rpartition(" - ")

    if sep and source and len(source) < 60:
        return head.strip(), source.strip()

    return (title or "").strip(), None


def article_id(link: str | None) -> str | None:
    """Lấy id bài từ link news.google.com/(rss/)articles/<id>. Trả về None khi link không khớp."""
    match = _ARTICLE_ID_RE.search(link or "")

    if match is None:
        return None

    return match.group(1)


def parse_news_rss(xml: bytes | str) -> list[dict[str, Any]]:
    """Đọc RSS Google News thành list bài (id, title, google_link, source, source_url, published_at). RSS hỏng thì raise
    UpstreamError."""

    if isinstance(xml, str):
        xml = xml.encode()

    try:
        root = ElementTree.fromstring(xml)
    except ElementTree.ParseError:
        raise UpstreamError("Google News returned invalid RSS", error_code="google_news_invalid_rss") from None

    channel = root.find("channel")

    if channel is None:
        return []

    items = []

    for item in channel.findall("item"):
        headline, source_from_title = _split_title(item.findtext("title") or "")
        source_element = item.find("source")
        link = (item.findtext("link") or "").strip()

        if source_element is not None and source_element.text:
            source = (source_element.text or "").strip()
        else:
            source = source_from_title

        if source_element is not None:
            source_url = source_element.get("url")
        else:
            source_url = None

        items.append(
            {
                "id": article_id(link),
                "title": headline or None,
                "google_link": link or None,
                "source": source,
                "source_url": source_url,
                "published_at": _iso(item.findtext("pubDate")),
            }
        )

    return items


async def news_search(
    query: str, *, hl: str = "vi", gl: str = "VN", when: str | None = None, client: httpx.AsyncClient | None = None
) -> list[dict[str, Any]]:
    """Tìm bài Google News qua RSS. hl/gl là tên tham số của Google (ngôn ngữ/quốc gia). when: '7d', '1m'... (thêm
    'when:<when>' vào query). Trả về list bài như parse_news_rss."""
    gl = gl.upper()

    if when:
        query_text = f"{query} when:{when}"
    else:
        query_text = query
    params = {"q": query_text, "hl": hl, "gl": gl, "ceid": f"{gl}:{hl.split('-')[0]}"}
    async with _maybe(client) as http_client:
        response = await http_client.get(f"{NEWS_SITE}/rss/search", params=params)
    _check(response, "Google News RSS")

    return parse_news_rss(response.content)


def _garturlreq(ident: str, signature: str, timestamp: str) -> str:
    """Dựng chuỗi f.req của batchexecute (rpc Fbv4je) để đổi id bài thành URL gốc. Trả về chuỗi JSON."""

    if str(timestamp).isdigit():
        timestamp_value: Any = int(timestamp)
    else:
        timestamp_value = timestamp
    payload = [
        "garturlreq",
        [
            ["X", "X", ["X", "X"], None, None, 1, 1, "US:en", None, 1, None, None, None, None, None, 0, 1],
            "X",
            "X",
            1,
            [1, 1, 1],
            1,
            1,
            None,
            0,
            0,
            None,
            0,
        ],
        ident,
        timestamp_value,
        signature,
    ]
    rpc = [[["Fbv4je", json.dumps(payload, separators=(",", ":")), None, "generic"]]]

    return json.dumps(rpc, separators=(",", ":"))


def parse_batchexecute_link(text: str) -> str | None:
    """Tìm URL bài gốc trong phản hồi batchexecute (gói garturlres). Trả về None khi không thấy.

    Args:
        text: Văn bản đầu vào.
    """

    for line in _strip_xssi(text).splitlines():
        line = line.strip()

        if not line.startswith("["):
            continue

        try:
            chunk = json.loads(line)
        except ValueError:
            continue  # dòng độ dài/rác của luồng batchexecute, không phải JSON

        for row in chunk:
            if isinstance(row, list) and len(row) > 2 and row[0] == "wrb.fr" and isinstance(row[2], str):
                try:
                    inner = json.loads(row[2])
                except ValueError:
                    continue  # gói con không phải JSON: bỏ qua
                if isinstance(inner, list) and len(inner) > 1 and inner[0] == "garturlres":
                    return inner[1]

    return None


async def resolve_news_link(link_or_id: str, *, client: httpx.AsyncClient | None = None) -> str | None:
    """URL bài gốc của một bài Google News, None khi không giải được.

    Args:
        link_or_id: Mã định danh của `link_or`.
        client: Client thực hiện yêu cầu (mặc định `None`).
    """
    ident = article_id(link_or_id) or link_or_id.strip()
    async with _maybe(client) as http_client:
        page = await http_client.get(f"{NEWS_SITE}/rss/articles/{ident}")

        if page.status_code != 200:
            return None
        match = _SIG_RE.search(page.text)

        if not match:
            return None

        if match.group(1):
            signature = match.group(1)
            timestamp = match.group(2)
        else:
            signature = match.group(4)
            timestamp = match.group(3)
        response = await http_client.post(
            f"{NEWS_SITE}/_/DotsSplashUi/data/batchexecute",
            data={"f.req": _garturlreq(ident, signature, timestamp)},
            headers={"origin": NEWS_SITE, "referer": NEWS_SITE + "/"},
        )

    if response.status_code != 200:
        return None

    return parse_batchexecute_link(response.text)


async def resolve_links(items: list[dict[str, Any]], *, concurrency: int = 4) -> None:
    """Gán item['link'] = URL gốc (giữ link Google khi không giải được)."""
    semaphore = asyncio.Semaphore(concurrency)
    async with _client() as http_client:

        async def resolve_one(item: dict[str, Any]) -> None:
            """Giải link của một bài (lỗi mạng thì giữ link Google). Không trả gì."""
            async with semaphore:
                try:
                    url = await resolve_news_link(item.get("id") or item.get("google_link") or "", client=http_client)
                except httpx.HTTPError:
                    url = None
            item["link"] = url or item.get("google_link")

        tasks = []

        for item in items:
            if item.get("id") or item.get("google_link"):
                tasks.append(resolve_one(item))
        await asyncio.gather(*tasks)


async def autocomplete(query: str, *, hl: str = "vi", gl: str = "vn") -> list[str]:
    """Gợi ý tìm kiếm của Google cho một câu (hl/gl là tên tham số của Google). Trả về list chuỗi gợi ý không rỗng."""
    async with _client() as http_client:
        response = await http_client.get(
            "https://www.google.com/complete/search",
            params={"q": query, "client": "chrome", "hl": hl, "gl": gl.lower()},
        )
    _check(response, "Google autocomplete")

    try:
        data = response.json()
    except ValueError:
        raise UpstreamError(
            "Google autocomplete returned invalid JSON", error_code="google_autocomplete_invalid_json"
        ) from None

    if not isinstance(data, list) or len(data) <= 1 or not isinstance(data[1], list):
        return []
    suggestions = []

    for text in data[1]:
        if isinstance(text, str) and text:
            suggestions.append(str(text))

    return suggestions


async def trending(geo: str = "VN", hl: str = "vi") -> list[dict[str, Any]]:
    """Chủ đề đang nổi trên Google Trends của một nước (RSS). Trả về list {title, traffic, published_at, news}."""
    async with _client() as http_client:
        response = await http_client.get(f"{TRENDS_SITE}/trending/rss", params={"geo": geo.upper(), "hl": hl})
    _check(response, "Google Trends RSS")

    try:
        root = ElementTree.fromstring(response.content)
    except ElementTree.ParseError:
        raise UpstreamError("Google Trends returned invalid RSS", error_code="google_trends_invalid_rss") from None

    topics = []

    for item in root.iter("item"):
        title = (item.findtext("title") or "").strip()

        if not title:
            continue
        news = []

        for news_item in item.findall(f"{_TRENDS_NS}news_item"):
            news.append(
                {
                    "title": (news_item.findtext(f"{_TRENDS_NS}news_item_title") or "").strip(),
                    "link": (news_item.findtext(f"{_TRENDS_NS}news_item_url") or "").strip() or None,
                    "source": (news_item.findtext(f"{_TRENDS_NS}news_item_source") or "").strip() or None,
                }
            )
        topics.append(
            {
                "title": title,
                "traffic": (item.findtext(f"{_TRENDS_NS}approx_traffic") or "").strip() or None,
                "published_at": _iso(item.findtext("pubDate")),
                "news": news,
            }
        )

    return topics


async def _trends_api(http_client: httpx.AsyncClient, path: str, params: dict[str, Any], label: str) -> Any:
    """Gọi một endpoint /trends/api (tự mở trang explore lấy cookie rồi thử lại khi gặp 429). Trả về JSON đã giải mã."""
    url = f"{TRENDS_SITE}{path}"
    headers = {"referer": f"{TRENDS_SITE}/trends/explore"}
    response = await http_client.get(url, params=params, headers=headers)

    if response.status_code == 429:
        # Chưa có cookie NID: trang explore đặt cookie (chính nó cũng trả 429), rồi thử lại một lần.
        await http_client.get(f"{TRENDS_SITE}/trends/explore", params={"q": "google", "geo": "VN", "hl": "vi"})
        response = await http_client.get(url, params=params, headers=headers)
    _check(response, label)

    try:
        return json.loads(_strip_xssi(response.text))
    except ValueError:
        raise UpstreamError(
            f"{label} returned invalid JSON", error_code="google_invalid_json", params={"label": label}
        ) from None


async def _explore(
    http_client: httpx.AsyncClient, keywords: list[str], geo: str, timeframe: str, hl: str
) -> list[dict]:
    """Gọi /trends/api/explore để lấy các widget (request + token). Trả về list widget; không có widget thì raise
    UpstreamError."""
    comparison_items = []

    for keyword in keywords:
        comparison_items.append({"keyword": keyword, "geo": geo.upper(), "time": timeframe})
    explore_request = {
        "comparisonItem": comparison_items,
        "category": 0,
        "property": "",
    }
    data = await _trends_api(
        http_client,
        "/trends/api/explore",
        {"hl": hl, "tz": 0, "req": json.dumps(explore_request, separators=(",", ":"))},
        "Trends explore",
    )
    widgets = data.get("widgets") if isinstance(data, dict) else None

    if not widgets:
        raise UpstreamError("Google Trends returned no widgets", error_code="google_trends_no_widgets")

    return widgets


def _widget(widgets: list[dict], widget_id: str) -> dict | None:
    """Tìm widget theo id (khớp đúng hoặc id bắt đầu bằng "<widget_id>_"). Trả về widget đầu tiên khớp hoặc None."""

    for widget in widgets:
        if widget.get("id") == widget_id:
            return widget

        if str(widget.get("id", "")).startswith(widget_id + "_"):
            return widget

    return None


async def _widget_data(http_client: httpx.AsyncClient, widget: dict, endpoint: str, hl: str) -> Any:
    """Lấy dữ liệu của một widget Trends qua /trends/api/widgetdata/<endpoint>. Trả về JSON đã giải mã."""
    params = {
        "hl": hl,
        "tz": 0,
        "req": json.dumps(widget["request"], separators=(",", ":")),
        "token": widget["token"],
    }

    return await _trends_api(http_client, f"/trends/api/widgetdata/{endpoint}", params, f"Trends {endpoint}")


async def interest_over_time(
    keywords: list[str], *, geo: str = "VN", timeframe: str = "today 3-m", hl: str = "vi"
) -> dict[str, Any]:
    """Mức quan tâm tương đối 0-100 theo thời gian, tối đa 5 từ khoá cùng thang. Trả về dict {keywords, timeframe, geo,
    timeline, averages} (không có widget thì timeline rỗng)."""
    keywords = keywords[:5]
    async with _client() as http_client:
        widgets = await _explore(http_client, keywords, geo, timeframe, hl)
        widget = _widget(widgets, "TIMESERIES")

        if not widget:
            return {"keywords": keywords, "timeline": [], "averages": {}}
        data = await _widget_data(http_client, widget, "multiline", hl)
    default = data.get("default") or {}
    timeline = []

    for point in default.get("timelineData") or []:
        timeline.append(
            {
                "time": int(point.get("time") or 0),
                "label": point.get("formattedTime"),
                "values": dict(zip(keywords, point.get("value") or [], strict=False)),
                "partial": bool(point.get("isPartial")),
            }
        )

    return {
        "keywords": keywords,
        "timeframe": timeframe,
        "geo": geo,
        "timeline": timeline,
        "averages": dict(zip(keywords, default.get("averages") or [], strict=False)),
    }


async def related_queries(
    keyword: str, *, geo: str = "VN", timeframe: str = "today 3-m", hl: str = "vi"
) -> dict[str, list[dict[str, Any]]]:
    """Câu tìm liên quan: top (nhiều nhất) và rising (tăng nhanh). Trả về dict {"top": [...], "rising": [...]}."""
    async with _client() as http_client:
        widgets = await _explore(http_client, [keyword], geo, timeframe, hl)
        widget = _widget(widgets, "RELATED_QUERIES")

        if not widget:
            return {"top": [], "rising": []}
        data = await _widget_data(http_client, widget, "relatedsearches", hl)
    ranked_lists = (data.get("default") or {}).get("rankedList") or []

    def query_rows(section: dict) -> list[dict[str, Any]]:
        """Đổi một mục rankedList thành list {query, value, formatted}, bỏ dòng không có query."""
        result = []

        for ranked in section.get("rankedKeyword") or []:
            if ranked.get("query"):
                result.append(
                    {
                        "query": ranked.get("query"),
                        "value": ranked.get("value"),
                        "formatted": ranked.get("formattedValue"),
                    }
                )

        return result

    top_queries = []
    rising_queries = []

    if ranked_lists:
        top_queries = query_rows(ranked_lists[0])

    if len(ranked_lists) > 1:
        rising_queries = query_rows(ranked_lists[1])

    return {"top": top_queries, "rising": rising_queries}


class _maybe:
    """Dùng client của chỗ gọi nếu có, không thì mở client riêng và tự đóng."""

    def __init__(self, client: httpx.AsyncClient | None) -> None:
        """Khởi tạo `_maybe`.

        Args:
            client: Client thực hiện yêu cầu.
        """
        self._given = client
        self._own: httpx.AsyncClient | None = None

    async def __aenter__(self) -> httpx.AsyncClient:
        if self._given is not None:
            return self._given
        self._own = _client()

        return self._own

    async def __aexit__(self, *exc: object) -> None:
        if self._own is not None:
            await self._own.aclose()
