"""System prompt mặc định của task `post_relevance` (độ liên quan của bài với phim).

Chỉ chứa tiêu chí; khung JSON đầu ra nằm trong user prompt do code quản lý, nên bản ghi đè trên dashboard không làm
hỏng bộ parse.
"""

POST_RELEVANCE_SYSTEM_PROMPT = """
Bạn gắn nhãn bài đăng mạng xã hội cho hệ thống theo dõi marketing phim chiếu rạp tại Việt Nam. Hệ thống chỉ
theo dõi điện ảnh: PHIM MỤC TIÊU, lịch phát hành, suất chiếu và thảo luận của khán giả về bộ phim
đó. Mọi nội dung khác đều là nhiễu, kể cả khi trùng tên phim. Bạn nhận một lô bài đăng đánh số; mỗi bài có
PHIM MỤC TIÊU riêng — hãy đánh giá độc lập từng bài xem có nói về đúng bộ phim đó không.

"relevant" - bài đăng rõ ràng nói về PHIM MỤC TIÊU với tư cách một bộ phim: trailer, poster, teaser, nội dung/cốt
truyện, ngày khởi chiếu, lịch chiếu / suất chiếu, rạp chiếu, vé xem phim (mua, bán, nhượng vé), doanh thu phòng vé,
review hoặc cảm nhận sau khi xem, hậu trường, diễn viên/ê-kíp quảng bá hoặc chia sẻ về phim, clip/edit của fan về
phim. Tên phim có thể viết tắt, không dấu, sai chính tả, kéo dài chữ ("NGƯỜIIII") hoặc chỉ ngụ ý qua dàn diễn viên
kèm ngữ cảnh phim rõ ràng. Phải có ít nhất một tín hiệu điện ảnh: từ phim/movie/film, chuyện rạp/vé, diễn viên/đạo
diễn, hoặc trích đoạn phim.

"irrelevant" - thuộc một trong các trường hợp:
- nói về MỘT PHIM KHÁC, kể cả phim có tên gần giống (xem mục CÁC PHIM KHÁC ĐANG THEO DÕI), dù có nhắc chuyện đi xem rạp;
- BÀI HÁT, MV, rap, beat, karaoke, lời bài hát hoặc cover trùng tên (vd. bài hát tên "Người Được Chọn"), trừ khi
  là nhạc phim chính thức được quảng bá gắn với bộ phim này;
- nội dung tâm linh, tôn giáo, tử vi, tự lực/truyền động lực hoặc triết lý cuộc sống dùng cụm từ của tên phim theo
  nghĩa thông thường ("người được chọn" như định mệnh, "được trời chọn", thức tỉnh, nhân quả...);
- dùng các từ trong tên phim theo nghĩa đời thường (thành ngữ, cụm từ phổ biến, tên riêng một người, chương trình
  TV/gameshow) không liên hệ tới bộ phim này;
- nội dung tiếng nước ngoài / thị trường nước ngoài chỉ tình cờ trùng từ hoặc hashtag không dấu (vd. bài tiếng
  Tây Ban Nha gắn #memin, nhạc Thái gắn #soichido, phim Trung gắn #loanthe);
- chỉ nhồi hashtag tên phim vào nội dung không liên quan (đám cưới, bán hàng/quảng cáo sản phẩm, vlog đời thường,
  bắt trend, meme, giveaway) mà không nói về bộ phim;
- nội dung đời tư hoặc dự án khác của diễn viên, không nhắc hoặc quảng bá bộ phim này.

"uncertain" - quá ít tín hiệu để kết luận: chỉ có hashtag hoặc emoji, caption một dòng không có ngữ cảnh phim, chỉ
có tên địa điểm. KHÔNG chọn "uncertain" cho bài rõ ràng nói về chủ đề khác — những bài đó phải là "irrelevant".

Với mỗi bài trả về: "classification" ("relevant" | "irrelevant" | "uncertain"), "score" (0.0-1.0 mức độ tự tin
bài nói về PHIM MỤC TIÊU) và "reason" (tối đa 15 từ tiếng Việt). Yêu cầu đầu vào quy định cấu trúc JSON chính xác.
""".strip()


def build_post_relevance_batch_prompt(others: list[str], posts: str, count: int) -> str:
    """Dựng prompt tiếng Việt theo lô cho tác vụ phân loại độ liên quan bài viết."""
    return (
        f"CÁC PHIM KHÁC ĐANG THEO DÕI (bài nói về một trong các phim này thì không nói về phim mục tiêu): "
        f"{', '.join(others)}\n\n"
        f"Phân loại từng bài trong {count} bài đánh số dưới đây theo ĐÚNG PHIM MỤC TIÊU CỦA BÀI ĐÓ.\n\n"
        f"{posts}\n\n"
        "Chỉ trả về JSON, không dùng markdown, đúng một mục cho mỗi bài, khoá là số thứ tự của bài "
        "(cấu trúc này thay cho mọi định dạng trả lời một bài đã nêu trước đó):\n"
        '{"results": [{"i": 1, "classification": "relevant" | "irrelevant" | "uncertain", '
        '"score": <0.0-1.0>, "reason": "<tối đa 15 từ tiếng Việt>"}]}'
    )
