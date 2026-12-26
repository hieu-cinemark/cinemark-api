"""Danh sách phim có tên thông dụng cần luật liên quan chặt hơn, kèm các tập slug đã tách sẵn."""

from __future__ import annotations

from pydantic import BaseModel


class RelevanceSettings(BaseModel):
    """Danh sách phim có tên thông dụng cần luật liên quan chặt hơn, kèm các tập slug đã tách sẵn."""

    # Phim "chặt": tên phim trùng cụm từ thông dụng, nên kể cả bài AI gán "related" cũng phải có
    # tín hiệu gắn với đúng phim (relevance_rules.film_context_reason: đạo diễn/diễn viên, "phim
    # <tên>", từ điện ảnh sát tên phim...) mới được hiện. Danh sách slug cách nhau bằng dấu phẩy.
    # Không bật cho mọi phim: với tên phim riêng biệt, 20-50% bài thật không có tín hiệu đó.
    # thêm cong-tru-nhan-chia - ViSoBERT gán "related" (độ tự tin ~1.0) cho mọi bài có cụm "cộng trừ nhân chia"
    # (bảng cửu chương, sách toán, nhạc chế); 1.245 bài như vậy đã được ẩn tay (danh sách ở ~/cinemark-ml/relabel_ctnc).
    # 26/11/2026 thêm 8 phim tên thông dụng (đo trên 3.000 bài luật nâng thành "related": tiết mục văn nghệ "Nhất quỷ nhì ma",
    # bài 2/9 "Tuyên ngôn độc lập", clip bida, phim bộ Trung Quốc "Nữ Binh Phong Hỏa", gameshow có Trấn Thành cho phim EM...).
    # 26/12/2026 bỏ huyet-thong: bài thật có tên diễn viên / #huyetthong bị lưu uncertain (no_film_context) hàng loạt.
    strict_relevance_movie_slugs: str = (
        "nguoi-duoc-chon,cong-tru-nhan-chia,nhat-quy-nhi-ma,em,tuyen-ngon-oc-lap,cao-thu-bi-a,nu-binh,vien-dan-cuoi-cung,"
        "lai-chi-vao-tim-em"
    )

    # Phim có tên là cụm từ thông dụng ("cộng, trừ, nhân, chia", "người mẹ xấu xa"): bài "uncertain" KHÔNG được nâng thành
    # liên quan chỉ vì có đủ tên phim (resolve_relevance, quy tắc full_title - 2026-10-16). Khác strict: không đụng bài
    # bộ phân loại đã gán "related".
    # 02/12/2026 - tên phim là cụm từ dùng hằng ngày ("trên con đường mới": chúc tốt nghiệp, đường giao thông, bài giảng): bài chỉ
    # được tính là của phim khi có tín hiệu phim (relevance_rules.common_phrase_reason) - nhẹ hơn strict: hashtag phim / tên diễn
    # viên vẫn đủ. Đo trên 2.016 bài của Trên Con Đường Mới: 2/238 bài rác lọt, ẩn thêm 52 bài phần lớn cũng là rác.
    # 22/12/2026 thêm dat-do: "Đất Đỏ" là tên huyện (Bà Rịa - Vũng Tàu), "Bãi Đất Đỏ" (Phú Quốc), bất động sản, bài hát/cải lương.
    common_phrase_movie_slugs: str = "tren-con-duong-moi,dat-do"
    # Cụm đặc trưng riêng của phim thuộc common_phrase_movie_slugs (không dấu), dạng "slug=cụm 1|cụm 2;slug2=...". Bài có hashtag
    # đúng tên phim (#DatDo) hoặc tên phim trong ngoặc kép + một cụm này thì tính là của phim: "Đất Đỏ" là phim về Võ Thị Sáu,
    # bài #datdo #vothisau là clip casting/tin phim dù caption không nói chữ "phim".
    common_phrase_context_terms: str = "dat-do=vo thi sau"
    ambiguous_title_movie_slugs: str = (
        "nguoi-duoc-chon,cong-tru-nhan-chia,nguoi-me-xau,hoang-hau-cuoi-cung,bo-sua-bay,yeu-sai-yeu-lai,"
        "con-mat-thu-ba,chuyen-di-nho-doi,me-min-giao-keo-voi-quy"
    )

    # Phim "chặt" CHỈ trên YouTube (16/11/2026): tìm theo tên phim trên YouTube ra cả video chỉ trùng cụm từ trong tiêu đề
    # ("mở con mắt thứ ba", gameshow "Chuyến Đi Nhớ Đời", truyện cổ tích "mẹ mìn") - mẫu 1 ngày: ~5/6 video Con Mắt Thứ Ba
    # đang hiện là tâm linh. Không bật cho nền tảng khác vì ở đó 20-50% bài thật không có tín hiệu phim (xem strict ở trên).
    youtube_strict_movie_slugs: str = "con-mat-thu-ba,chuyen-di-nho-doi,me-min-giao-keo-voi-quy,nguoi-me-xau"

    @property
    def ambiguous_title_movies(self) -> frozenset[str]:
        """Tập slug phim có tên dễ nhầm (ambiguous_title_movie_slugs đã tách)."""

        return frozenset(slug.strip() for slug in self.ambiguous_title_movie_slugs.split(",") if slug.strip())

    @property
    def strict_relevance_movies(self) -> frozenset[str]:
        """Tập slug phim "chặt" trên mọi nền tảng (strict_relevance_movie_slugs đã tách)."""

        return frozenset(slug.strip() for slug in self.strict_relevance_movie_slugs.split(",") if slug.strip())

    @property
    def youtube_strict_movies(self) -> frozenset[str]:
        """Tập slug phim "chặt" chỉ trên YouTube (youtube_strict_movie_slugs đã tách)."""

        return frozenset(slug.strip() for slug in self.youtube_strict_movie_slugs.split(",") if slug.strip())

    @property
    def common_phrase_movies(self) -> frozenset[str]:
        """Tập slug phim có tên là cụm từ thông dụng (common_phrase_movie_slugs đã tách)."""

        return frozenset(slug.strip() for slug in self.common_phrase_movie_slugs.split(",") if slug.strip())

    def common_phrase_terms_for(self, slug: str | None) -> tuple[str, ...]:
        """Cụm đặc trưng của phim trong common_phrase_context_terms (rỗng khi phim không được khai báo)."""

        for entry in self.common_phrase_context_terms.split(";"):
            name, _, terms = entry.partition("=")

            if name.strip() == slug:
                return tuple(term.strip() for term in terms.split("|") if term.strip())

        return ()

    def is_strict_movie(self, slug: str | None, platform: str | None) -> bool:
        """Phim "chặt" (cần tín hiệu gắn đúng phim mới hiện): mọi nền tảng, hoặc chỉ YouTube (youtube_strict_movie_slugs).

        Returns:
            `True` khi điều kiện được thoả mãn, `False` trong trường hợp còn lại.
        """

        return slug in self.strict_relevance_movies or (platform == "youtube" and slug in self.youtube_strict_movies)
