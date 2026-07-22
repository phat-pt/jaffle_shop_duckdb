# Lộ trình Upskill AWS cho Data Engineer

Phiên bản 1.0 — Tháng 7/2026. Xây dựng tiếp trên nền lab S3 + Glue + Athena + CloudFormation đã hoàn thành, và framework thiết kế 6 bước: Problem → Existing State → Logical → Physical → Validation → Operation.

## 1. Mục tiêu và nguyên tắc

Mục tiêu sau lộ trình (~8–10 tuần part-time): mentee tự thiết kế, deploy và vận hành được một data pipeline hoàn chỉnh trên AWS theo chuẩn enterprise (IaC, CI/CD, validation, monitoring), và trình bày được trade-off của từng lựa chọn kiến trúc.

#### Ba nguyên tắc xuyên suốt

- Design doc trước khi build: mỗi lab bắt buộc nộp design doc theo framework 6 bước (template ở Phụ lục A). Mentor review doc xong mới được build.

- Cấm dần console: Lab 1 cho phép thao tác console; từ Lab 2 mọi resource phải tạo qua CLI + CloudFormation; từ Lab 3 mọi thay đổi hạ tầng phải đi qua CI/CD pipeline, không deploy tay.

- Acceptance criteria đo được: mỗi lab có tiêu chí nghiệm thu định lượng, không chấp nhận “chạy được là xong”. Nghiệm thu bằng số liệu (bytes scanned, row count, thời gian trigger...).

#### Cadence review

- Cuối mỗi lab: mentee present 30 phút cho mentor/team — kiến trúc, trade-off, số liệu nghiệm thu, bài học.

- Giữa lab (checkpoint 1 lần/tuần): 15 phút — vướng ở đâu, có lệch scope không.

- Mọi câu hỏi cho mentor phải kèm theo: đã thử gì, log/error cụ thể, giả thuyết hiện tại.

## 2. Tổng quan lộ trình

| Lab | Chủ đề | Thời lượng | Service chính | Kỹ năng cốt lõi |
| --- | --- | --- | --- | --- |
| 1 | Parquet & Partitioning | 1 tuần | Athena, S3, Glue | Cost model, columnar format, partition projection |
| 2 | Batch ETL + Orchestration | 2 tuần | Glue ETL/Lambda, Step Functions | Idempotency, error handling, IaC thuần |
| 3 | Event-driven + CI/CD | 2 tuần | EventBridge, GitHub Actions, IAM OIDC | Trigger tự động, pipeline deploy, PR flow |
| 4 | dbt-athena với jaffle_shop | 2 tuần | Athena, dbt, S3 | Transformation layer, data quality test, reconciliation |
| 5 | Streaming cơ bản | 1–2 tuần | Kinesis Firehose, S3, Athena | Latency class, buffering trade-off |
| 6 | Operation & Game Day | 1 tuần | CloudWatch, SNS, Budgets | Monitoring, alerting, debug sự cố, runbook |

Thứ tự ưu tiên nếu quỹ thời gian hạn chế: Lab 1 → Lab 3 → Lab 4 (vá đúng ba điểm yếu hiện tại: chưa hiểu cost model, chưa có CI/CD, chưa có validation thật).

## 3. Chi tiết từng lab

### Lab 1 — Parquet & Partitioning: hiểu cost model của Athena

#### Bài toán

Mở rộng dataset customers lên ~1 triệu rows (viết script Python generate dữ liệu giả). Lưu song song hai bản: CSV thô và Parquet có partition theo ngày (dt=YYYY-MM-DD). Chạy cùng một bộ query trên cả hai và so sánh bytes scanned, thời gian chạy, chi phí ước tính.

#### Deliverables

- Design doc ngắn (1–2 trang) theo template Phụ lục A.

- Script generate + convert dữ liệu (Python/pyarrow, hoặc dùng Athena CTAS để convert — khuyến khích thử cả hai).

- Table dùng partition projection, không chạy crawler.

- Bảng so sánh: query × format × bytes scanned × thời gian × chi phí ($5/TB scanned).

#### Acceptance criteria

- Cùng một query có filter theo ngày: bytes scanned giảm ≥ 90% khi dùng Parquet + partition so với CSV không partition.

- Giải thích được (viết trong doc) vì sao SELECT * không hưởng lợi từ columnar format nhiều như SELECT vài cột.

- Table partition projection query được ngay khi có partition mới trên S3, không cần crawler hay MSCK REPAIR.

#### Tài liệu cần đọc

- Athena performance tuning (docs.aws.amazon.com/athena — Performance tuning).

- CTAS trong Athena; Partition projection.

- So sánh row-based vs columnar format (Parquet documentation).

### Lab 2 — Batch ETL + Orchestration

#### Bài toán

Xây pipeline raw → cleansed: file CSV upload vào prefix raw/ được job ETL (Glue PySpark hoặc Lambda + pandas/pyarrow — mentee tự chọn và giải trình trong design doc) làm sạch, chuẩn hóa schema và ghi Parquet vào prefix cleansed/. Orchestrate bằng Step Functions với retry và error handling.

#### Yêu cầu thiết kế bắt buộc

- Idempotent: chạy lại job trên cùng input không tạo duplicate ở cleansed/.

- File sai schema hoặc parse lỗi phải được chuyển vào prefix quarantine/ kèm log lý do, pipeline không chết giữa chừng.

- Step Functions có Retry (transient error) và Catch (đưa về state thất bại có kiểm soát + notification).

- Toàn bộ resource (job, state machine, IAM role, bucket) định nghĩa trong CloudFormation. Không tạo tay trên console.

#### Acceptance criteria

- Chạy pipeline 2 lần liên tiếp trên cùng input → row count ở cleansed/ không đổi.

- Đẩy 1 file cố tình sai schema → file nằm trong quarantine/, có log root cause, các file đúng vẫn được xử lý.

- Xóa stack và deploy lại từ template → pipeline hoạt động y hệt (chứng minh không có bước tay nào bị giấu).

#### Tài liệu cần đọc

- Glue ETL programming (PySpark) hoặc Lambda với S3; Step Functions error handling (Retry/Catch).

- Bài toán idempotency trong data pipeline (khái niệm chung, không gắn service).

### Lab 3 — Event-driven + CI/CD

#### Bài toán

Tự động hóa hai thứ: (1) pipeline Lab 2 tự chạy khi có file mới (S3 event → EventBridge → Step Functions), không ai bấm nút; (2) mọi thay đổi hạ tầng đi qua GitHub Actions: PR → cfn-lint/validate → deploy môi trường dev.

#### Yêu cầu thiết kế bắt buộc

- GitHub Actions xác thực vào AWS bằng IAM OIDC federation — cấm access key dài hạn trong secrets.

- Pipeline có tối thiểu: lint template (cfn-lint), validate, deploy; deploy chỉ chạy sau khi PR được merge.

- Role cho CI chỉ có quyền cần thiết (không AdministratorAccess).

#### Acceptance criteria

- Upload file vào raw/ → pipeline tự chạy và cleansed/ có dữ liệu mới trong ≤ 5 phút, không thao tác tay.

- Sửa template qua PR → Actions tự validate và deploy sau merge; chứng minh bằng lịch sử run trên GitHub.

- Demo được một PR bị pipeline chặn vì template lỗi (cố tình tạo lỗi để test).

#### Tài liệu cần đọc

- Amazon S3 Event Notifications với EventBridge; GitHub Actions configure-aws-credentials (OIDC).

- cfn-lint; CloudFormation deploy qua CLI trong CI.

### Lab 4 — dbt-athena trên chính jaffle_shop

#### Bài toán

Port project jaffle_shop từ dbt + DuckDB sang dbt-athena: seed data đẩy lên S3, models (staging → marts) chạy trên Athena, dbt tests đóng vai trò data quality checks, dbt docs generate làm documentation. Lab này tận dụng project mentee đã quen, nên toàn bộ effort dồn vào phần AWS.

#### Deliverables

- Branch mới trong repo jaffle_shop với profile dbt-athena, chạy được dbt build end-to-end.

- Bộ dbt tests: unique, not_null cho các key; ít nhất 1 test custom (ví dụ tổng order amount không âm).

- Bảng reconciliation: so sánh row count + 3–5 metrics chính giữa kết quả DuckDB và Athena.

- dbt build chạy trong GitHub Actions (nối tiếp kỹ năng Lab 3).

#### Acceptance criteria

- dbt build pass 100% (models + tests) trên Athena.

- Kết quả reconciliation DuckDB vs Athena khớp 100%; nếu lệch phải giải thích được root cause.

- CI chạy dbt build tự động trên mỗi PR vào branch chính của project.

#### Tài liệu cần đọc

- dbt-athena adapter documentation; dbt tests & data quality; dbt docs.

### Lab 5 — Streaming cơ bản

#### Bài toán

Script generator gửi event (giả lập order events) vào Kinesis Data Firehose; Firehose buffer và ghi xuống S3 với dynamic partitioning; Athena query dữ liệu near-real-time. Mục tiêu chính là hiểu latency class và trade-off buffering, không phải xây hệ streaming production.

#### Acceptance criteria

- Event gửi vào Firehose xuất hiện trong kết quả query Athena trong ≤ 5 phút.

- Trong design doc: giải thích trade-off buffer size vs buffer interval (latency vs số file nhỏ vs cost), và vì sao nhiều file nhỏ làm Athena chậm.

- Ước tính chi phí Firehose + S3 + Athena cho throughput giả định 100 events/giây.

#### Tài liệu cần đọc

- Kinesis Data Firehose delivery to S3; dynamic partitioning; small files problem với Athena.

### Lab 6 — Operation & Game Day

#### Bài toán

Phần 1 — Observability: gắn monitoring vào pipeline Lab 2/3: CloudWatch alarm cho job failure, freshness check (cleansed/ không có dữ liệu mới sau X giờ thì alert), SNS gửi notification, Budget alert cho tài khoản. Viết runbook cho từng alert: ý nghĩa, bước kiểm tra, cách xử lý, escalation.

Phần 2 — Game Day: mentor chủ động gây 3 sự cố (không báo trước nội dung): (a) thu hồi một IAM permission của pipeline; (b) đẩy file sai schema/corrupt; (c) xóa một partition hoặc sửa metadata trong Glue Catalog. Mentee phải phát hiện qua alert/monitoring, debug ra root cause, khắc phục, và viết post-mortem.

#### Acceptance criteria

- Mỗi alarm đều có owner và runbook entry tương ứng (alert không có action là alert vô nghĩa).

- Cả 3 sự cố Game Day: phát hiện được qua monitoring (không phải mentor báo), tìm ra root cause, fix, và có post-mortem theo format: timeline — root cause — fix — phòng ngừa.

#### Tài liệu cần đọc

- CloudWatch alarms & metrics; SNS; AWS Budgets; mẫu blameless post-mortem (SRE handbook — khái niệm chung).

## 4. Cost challenge (chạy song song toàn lộ trình)

- Ngân sách: 5–10 USD/tháng (đa số lab nằm trong Free Tier nếu cẩn thận).

- Hàng tuần mentee mở Cost Explorer, ghi lại chi phí theo service và giải trình từng khoản trong 5 phút ở buổi checkpoint.

- Bắt buộc bật Budget alert ngay tuần đầu tiên, trước mọi lab.

- Cuối lộ trình: viết 1 trang tổng kết “nếu chạy production với 100× data volume thì chi phí đổi thế nào, tối ưu ở đâu”.

## 5. Gắn với chứng chỉ (tùy chọn nhưng khuyến khích)

AWS Certified Data Engineer – Associate (DEA-C01) map gần như 1:1 với lộ trình, dùng làm khung kiến thức và mục tiêu cuối:

| Domain DEA-C01 | Tỷ trọng | Lab tương ứng |
| --- | --- | --- |
| Data Ingestion & Transformation | 34% | Lab 2, 3, 5 |
| Data Store Management | 26% | Lab 1, 4 |
| Data Operations & Support | 22% | Lab 6 |
| Data Security & Governance | 18% | Xuyên suốt (IAM trong mọi lab) |

Lộ trình gợi ý: hoàn thành 6 lab → 3–4 tuần luyện đề → thi. Nếu muốn nền tảng rộng hơn về hạ tầng, có thể thay bằng Solutions Architect – Associate (SAA-C03), nhưng DEA sát với công việc data engineer hơn.

## Phụ lục A — Template design doc (nộp trước mỗi lab)

Mỗi mục chỉ cần vài gạch đầu dòng, tổng độ dài 1–3 trang. Mục nào không áp dụng cho lab thì ghi rõ “N/A vì...” — không được bỏ trống.

#### 1. Problem & DoD

- Bài toán là gì; input/output; ai consume, phục vụ mục đích gì.

- Latency class: batch / near-real-time / real-time. Data volume và tăng trưởng dự kiến.

- Acceptance criteria đo được (chép từ lab hoặc tự bổ sung).

#### 2. Existing state

- Hệ thống/tài nguyên đang có gì (kể cả từ lab trước); reuse được gì; assumption về account, region, quota.

#### 3. Logical design

- Sơ đồ source → transformation → sink, độc lập với tên service AWS ở mức có thể.

- Schema, granularity, partitioning; xử lý duplicate, late data, partial failure, backfill (hoặc ghi rõ out-of-scope).

- PII/sensitive data; data quality checks dự kiến.

#### 4. Physical mapping

- Chọn service nào, vì sao; ít nhất 1 option so sánh theo cost / complexity / maintainability / risk.

- IAM và security boundary; ước lượng chi phí.

#### 5. Validation plan

- Test gì, số liệu nào chứng minh đúng (row count, reconciliation, negative test).

#### 6. Deployment & rollback

- Deploy qua đâu (CLI/CI/CD); rollback code khác gì recovery data; cleanup order.

#### 7. Operation

- Monitor gì, alert nào, ai xử lý, runbook ở đâu.

## Phụ lục B — Checklist review cho mentor

- Design doc: acceptance criteria có đo được không? Trade-off có thật hay chỉ liệt kê một option?

- Mỗi quyết định kiến trúc: hỏi “nếu thay service X bằng Y thì đổi gì?” — trả lời được nghĩa là hiểu logical design.

- IAM: mentee giải thích được từng permission trong role vì sao cần? Có permission thừa không?

- Số liệu nghiệm thu: tự đo hay chép từ tài liệu? Yêu cầu demo lại live ít nhất 1 tiêu chí.

- Buổi present cuối lab: 30 phút, có ít nhất 5 phút hỏi xoáy vào trade-off và failure mode.

- Sau mỗi lab, mentor ghi 3 dòng feedback: điểm tốt nhất / lỗ hổng lớn nhất / trọng tâm lab sau.
