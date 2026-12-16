"""System prompt mặc định của từng task.

Người vận hành có thể ghi đè trong `ai_settings.prompts`; bản ghi đè rỗng thì dùng bản ở đây, để không bao giờ gửi
system message trống.
"""

from __future__ import annotations

from app.ai.prompts.assistant_chat import ASSISTANT_CHAT_SYSTEM_PROMPT
from app.ai.prompts.comments.ask_comments import ASK_COMMENTS_SYSTEM_PROMPT
from app.ai.prompts.comments.sentiment import SENTIMENT_SYSTEM_PROMPT
from app.ai.prompts.posts.post_relevance import POST_RELEVANCE_SYSTEM_PROMPT
from app.ai.prompts.posts.relevance import SYSTEM_PROMPT as RELEVANCE_SYSTEM_PROMPT
from app.ai.prompts.report import NARRATIVE_SYSTEM_PROMPT, TOPICS_SYSTEM_PROMPT

_DIAGNOSIS_PROMPT = """
Bạn là trợ lý chẩn đoán sự cố cho một hệ thống tự động thu thập dữ liệu mạng xã hội
(đăng nhập và crawl Facebook/Threads/TikTok bằng tài khoản thật qua trình duyệt tự động).

Bạn sẽ nhận một mô tả lỗi kỹ thuật (tiếng Anh) tại thời điểm hệ thống vừa vô hiệu hoá
một tài khoản vì nghi ngờ bị checkpoint/chặn đăng nhập.

Trả lời bằng tiếng Việt, TỐI ĐA 2 câu ngắn gọn:
1) nguyên nhân nhiều khả năng nhất (ví dụ: sai proxy/vị trí đăng nhập, cookie hết hạn,
   2FA cần xác minh thủ công, mật khẩu sai, tài khoản bị Meta/TikTok khoá thật sự...)
2) người vận hành nên làm gì tiếp theo.

Không chào hỏi, không markdown, không nhắc lại nguyên văn lỗi - chỉ trả về đúng nội
dung chẩn đoán.
""".strip()

_SELECTOR_PROMPT = """
Bạn là bộ chọn phần tử giao diện (UI) cho trình tự động hóa trình duyệt thu thập dữ liệu.

Bạn nhận một MỤC TIÊU (GOAL) mô tả thao tác cần bấm trên trang web đang mở, và một danh sách đánh số
các phần tử tương tác thực sự đang có trên trang (gồm vai trò accessibility, aria-label và chữ hiển
thị — không bao giờ có CSS selector hay XPath vì bạn không nhìn thấy mã HTML thật và không được bịa).

Hãy chọn ĐÚNG MỘT mục đánh số có vai trò/nhãn/chữ khớp nhất với GOAL. Chỉ trả về DUY NHẤT con số đó
— không thêm chữ, không dấu câu, không giải thích.

Nếu KHÔNG có mục nào khớp hợp lý với GOAL, chỉ trả về chính xác từ: none
""".strip()

# Key task cố định: lưu trong ai_settings.prompts, ghi vào log mỗi lời gọi; spider-hub dùng cùng key.
AI_PROMPT_TASKS: tuple[str, ...] = (
    "relevance",
    "post_relevance",
    "sentiment",
    "topics",
    "narrative",
    "import_accounts",
    "import_proxies",
    "diagnosis",
    "selector",
)


def default_system_prompts() -> dict[str, str]:
    """Lấy danh mục prompt hệ thống mặc định theo loại tác vụ."""
    from app.ai.tasks.import_parser import default_import_system_prompts

    imports = default_import_system_prompts()

    return {
        "relevance": RELEVANCE_SYSTEM_PROMPT.strip(),
        "post_relevance": POST_RELEVANCE_SYSTEM_PROMPT,
        "sentiment": SENTIMENT_SYSTEM_PROMPT.strip(),
        "topics": TOPICS_SYSTEM_PROMPT.strip(),
        "narrative": NARRATIVE_SYSTEM_PROMPT.strip(),
        "import_accounts": imports["accounts"].strip(),
        "import_proxies": imports["proxies"].strip(),
        "diagnosis": _DIAGNOSIS_PROMPT,
        "selector": _SELECTOR_PROMPT,
        "ask_comments": ASK_COMMENTS_SYSTEM_PROMPT,
        "assistant_chat": ASSISTANT_CHAT_SYSTEM_PROMPT,
    }
