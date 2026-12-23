# app/services/relevance

Độ liên quan của bài với phim: luật cố định lúc ingest (`relevance_rules.py`), đánh dấu bài hưởng ứng trend
(`trend_posts.py`), dọn bài không liên quan khỏi D1 (`cleanup.py`).

Quyết định nhãn CUỐI của một bài chỉ nằm ở `decide.py` (`final_relevance`): ingest, job `relabel_post_relevance` và CLI `scripts/tools/relabel.py` đều gọi hàm này.
