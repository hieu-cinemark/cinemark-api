# deploy/vps

`deploy-repo.sh`: kéo code mới, cài thư viện và restart service. GitHub Actions chạy khi push `main` (cần biến
`DEPLOY_ENABLED`).

Với cinemark-api script luôn deploy nhánh `main`: fetch, checkout `main` nếu đang ở nhánh khác (từ chối khi working tree có
thay đổi chưa commit), rồi `git pull --ff-only origin main`. Danh sách unit restart mặc định là `cinemark-api-web cinemark-scheduler
cinemark-ingest cinemark-lake-writer cinemark-relabel` (chỉ restart unit đang chạy), ghi đè bằng biến `DEPLOY_UNITS`.
