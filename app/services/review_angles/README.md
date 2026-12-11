# app/services/review_angles

`review_angles.py`: gom góc nhìn từ bài sau Premiere, ghi R2 cho Worker đọc. Nhịp ~3 phút; 1 phút khi có phim ưu tiên.
Phần gọi AI ở `app/ai/tasks/posts/review_angles.py`. Thiết kế: [../../../docs/review-angles-va-attack.md](../../../docs/review-angles-va-attack.md).

Ưu tiên một phim (đọc liên tục, ngân sách token ước lượng):

```bash
redis-cli SET social_crawler:review_angles:focus '{"movieId":"<movie_id>","tokenBudget":5000000}'
```
