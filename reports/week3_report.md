<div align="center">

**TRƯỜNG ĐH CÔNG NGHỆ KỸ THUẬT TP. HỒ CHÍ MINH**  
**KHOA CÔNG NGHỆ THÔNG TIN**

# BÁO CÁO TUẦN 3

</div>

* **Môn học:** Điện toán đám mây
* **Tên đề tài:** Asynchronous Order-Processing Queue with SQS, DLQ and Lambda
* **GVHD:** Huỳnh Xuân Phụng
* **Môi trường triển khai:** AWS Learner Lab, Account ID `389378791079`, Region `us-east-1`, sử dụng `LabRole`

### Danh sách sinh viên thực hiện

| MSSV | Họ và tên |
| :--- | :--- |
| 24110049 | Nguyễn Tài Phước |
| 24110304 | Đặng Nhật Phúc |

* **Repo GitHub:** https://github.com/24110049NguyenTaiPhuoc/ReportCloudComputing (nhánh `Week-3`)
* **Commit tuần 3:**
  * [`edba817`](https://github.com/24110049NguyenTaiPhuoc/ReportCloudComputing/commit/edba817): Add files via upload, 23 ảnh bằng chứng (22/12/2026, Phước)
  * [`8286f6f`](https://github.com/24110049NguyenTaiPhuoc/ReportCloudComputing/commit/8286f6f): week3: report (24/12/2026, Phúc)
  * [`7338c4a`](https://github.com/24110049NguyenTaiPhuoc/ReportCloudComputing/commit/7338c4a): report: update (24/12/2026, Phúc)
  * [`6d54bd8`](https://github.com/24110049NguyenTaiPhuoc/ReportCloudComputing/commit/6d54bd8): Add files via upload, mã nguồn tuần 3 trong `Code/` (25/12/2026, Phước)
* **Bằng chứng tuần 3 (23 ảnh ngày 22/12/2026):** [`Evidence_Week3/`](https://github.com/24110049NguyenTaiPhuoc/ReportCloudComputing/tree/Week-3/Evidence_Week3)
* **Cập nhật theo góp ý tuần 2:**
  * Mã nguồn tuần 2 đã được duyệt tại commit [`b6d0ae1a`](https://github.com/24110049NguyenTaiPhuoc/ReportCloudComputing/commit/b6d0ae1a) (19/12/2026, nhánh `Week-2`) thay vì chỉ dẫn commit báo cáo `fc1e44e`.
  * Toàn bộ số liệu trong báo cáo tuần 3 đã được đối chiếu trực tiếp với ảnh chụp bằng chứng; Worklog tách riêng giờ làm thực tế theo từng ngày (Phụ lục A).

---

## 1. Mục tiêu tuần 3

Tích hợp giám sát, cảnh báo tự động, kiểm tra bảo mật và chuẩn bị tự động hóa triển khai cho hệ thống xử lý đơn hàng bất đồng bộ trên AWS (stack `orders-app` từ `template.yaml`):

* Thiết lập hệ thống cảnh báo **CloudWatch Alarms → SNS** (`orders-app-alerts`) cho 3 nhóm chỉ số bắt buộc: số tin nhắn trong DLQ (`> 0`), tuổi tin nhắn cũ nhất (`ApproximateAgeOfOldestMessage > 300 s`) và lỗi chưa xử lý của Lambda (`Errors > 0`), kèm giải thích cơ sở lựa chọn ngưỡng và xây dựng **CloudWatch Dashboard** (`orders-app-overview`).
* Đóng gói toàn bộ hạ tầng thành **một template CloudFormation/SAM duy nhất có tham số hóa** (`template.yaml`), tuân thủ quyền `LabRole` (không tạo tài nguyên IAM) và giới hạn tối đa 10 Lambda chạy đồng thời.
* Kiểm tra cấu hình bảo mật như S3 Public Access Block, mã hóa DynamoDB, tắt chế độ mô phỏng lỗi `AllowSimulation=false`, gắn tag `Project`/`Owner`.
* Chuẩn bị pipeline **CI/CD** và chạy kiểm thử tự động produce/consume end-to-end trên stack `orders-app`.

## 2. Phân công

| Thành viên | Vai trò | Công việc chính trong Tuần 3 |
| :--- | :--- | :--- |
| **24110049** – Nguyễn Tài Phước | Trưởng nhóm | Triển khai stack `orders-app`, xác nhận SNS, kích hoạt kiểm chứng các CloudWatch Alarm, chạy test tích hợp, thử nghiệm triển khai CI/CD và chụp 23 ảnh bằng chứng |
| **24110304** – Đặng Nhật Phúc | Thành viên | Đọc hiểu `template.yaml`, script `trigger_alarms.py` và bộ test tích hợp; đối chiếu 23 ảnh bằng chứng với số liệu thực tế; viết giải thích ngưỡng cảnh báo và hoàn thiện báo cáo tuần 3 |

## 3. Kiến trúc, template và mã nguồn

### 3.1 Kiến trúc hệ thống và ngân sách đồng thời

Luồng xử lý chính được mở rộng thêm lớp giám sát và cảnh báo tự động:

`Client / Script` → `HTTP API Gateway (POST /orders?queue=standard|fifo)` → `Producer Lambda` → `SQS (Standard / FIFO)` → `Processor Lambda` → `DynamoDB (orders-app-orders)`

* **Cơ chế chịu lỗi & DLQ:** Mỗi hàng đợi chính gắn kèm một DLQ (`maxReceiveCount = 3`, `VisibilityTimeout = 60` giây). Tin nhắn lỗi định dạng được báo lỗi riêng lẻ qua `ReportBatchItemFailures` và chuyển sang DLQ sau 3 lần nhận thất bại mà không làm crash hàm Lambda.
* **Lớp giám sát mới ở Tuần 3:** Gồm **7 CloudWatch Alarms** gửi thông báo qua **SNS Topic** `orders-app-alerts` tới email `24110049@student.hcmute.edu.vn` (đã xác nhận subscription — [083335.png](https://github.com/24110049NguyenTaiPhuoc/ReportCloudComputing/blob/Week-3/Evidence_Week3/Screenshot%202026-12-22%20083335.png)) và **1 CloudWatch Dashboard** (`orders-app-overview`).
* **Ngân sách đồng thời (giới hạn ≤ 10 Lambda của Learner Lab):** Giới hạn trực tiếp trên Event Source Mapping: **Standard Processor (4) + FIFO Processor (4) + Producer (~2) ≤ 10**.

### 3.2 Cấu hình stack `orders-app` (`template.yaml`)

Stack `orders-app` được triển khai thành công (`Successfully created/updated stack - orders-app` — [083528.png](https://github.com/24110049NguyenTaiPhuoc/ReportCloudComputing/blob/Week-3/Evidence_Week3/Screenshot%202026-12-22%20083528.png)) chỉ sử dụng `LabRole` có sẵn:

* **Tài nguyên triển khai ([094351.png](https://github.com/24110049NguyenTaiPhuoc/ReportCloudComputing/blob/Week-3/Evidence_Week3/Screenshot%202026-12-22%20094351.png)):** 7 CloudWatch Alarms, 1 CloudWatch Dashboard (`orders-app-overview`), 1 SNS Topic + 1 SNS Subscription, 2 hàng đợi SQS chính + 2 DLQ, 1 bảng DynamoDB (`orders-app-orders`), 3 hàm Lambda (`orders-app-producer`, `orders-app-processor-standard`, `orders-app-processor-fifo`), 2 Event Source Mapping, HTTP API + Stage + Permission và các CloudWatch Log Groups. Tất cả đạt trạng thái `CREATE_COMPLETE` (riêng `StandardProcessor` và `FifoProcessor` hiển thị `UPDATE_COMPLETE` do được cập nhật lại tham số `AllowSimulation` sau khi kích hoạt alarm).
* **Outputs chính ([083528.png](https://github.com/24110049NguyenTaiPhuoc/ReportCloudComputing/blob/Week-3/Evidence_Week3/Screenshot%202026-12-22%20083528.png)):** `ApiUrl`, `StandardQueueUrl`, `FifoQueueUrl`, `StandardDlqUrl`, `FifoDlqUrl`, `TableName=orders-app-orders`, `ProducerName`, `StandardProcessorName`, `FifoProcessorName`, `AlertTopicArn`, `DashboardName=orders-app-overview`.
* **Tham số mặc định của `template.yaml` ([094430.png](https://github.com/24110049NguyenTaiPhuoc/ReportCloudComputing/blob/Week-3/Evidence_Week3/Screenshot%202026-12-22%20094430.png)):** `StdBatchSize=10`, `FifoBatchSize=10`, `StdMaxConcurrency=4`, `FifoMaxConcurrency=4`, `MaxReceiveCount=3`, `VisibilityTimeoutSeconds=60`, `OldestMessageAgeThresholdSeconds=300`, `ProcessorMemoryMb=256`, `ProcessorTimeoutSeconds=10`, `BatchingWindowSeconds=1`, `LogRetentionDays=7`, `ProjectTag=order-queue-lab`, `OwnerTag=24110049`, `AllowSimulation=true` *(giá trị mặc định trong template; cấu hình đang chạy thực tế đã được đặt về `false`, xem Mục 7)*.

### 3.3 Danh mục mã nguồn

* **Mã nguồn Tuần 2 (commit [`b6d0ae1a`](https://github.com/24110049NguyenTaiPhuoc/ReportCloudComputing/commit/b6d0ae1a), nhánh `Week-2`):**
  * Template lõi: [`template-core.yaml`](https://github.com/24110049NguyenTaiPhuoc/ReportCloudComputing/blob/b6d0ae1a/reports/Week2_Report/order-queue-lab/template-core.yaml)
  * Lambda Producer & Processor: [`src/producer/app.py`](https://github.com/24110049NguyenTaiPhuoc/ReportCloudComputing/blob/b6d0ae1a/reports/Week2_Report/order-queue-lab/src/producer/app.py), [`src/processor/app.py`](https://github.com/24110049NguyenTaiPhuoc/ReportCloudComputing/blob/b6d0ae1a/reports/Week2_Report/order-queue-lab/src/processor/app.py)
  * Script triển khai & kiểm thử: [`scripts/deploy.sh`](https://github.com/24110049NguyenTaiPhuoc/ReportCloudComputing/blob/b6d0ae1a/reports/Week2_Report/order-queue-lab/scripts/deploy.sh), [`scripts/loadtest.py`](https://github.com/24110049NguyenTaiPhuoc/ReportCloudComputing/blob/b6d0ae1a/reports/Week2_Report/order-queue-lab/scripts/loadtest.py), [`scripts/demo_idempotency.py`](https://github.com/24110049NguyenTaiPhuoc/ReportCloudComputing/blob/b6d0ae1a/reports/Week2_Report/order-queue-lab/scripts/demo_idempotency.py), [`scripts/demo_retry.py`](https://github.com/24110049NguyenTaiPhuoc/ReportCloudComputing/blob/b6d0ae1a/reports/Week2_Report/order-queue-lab/scripts/demo_retry.py), [`scripts/demo_malformed.py`](https://github.com/24110049NguyenTaiPhuoc/ReportCloudComputing/blob/b6d0ae1a/reports/Week2_Report/order-queue-lab/scripts/demo_malformed.py)
  * Unit tests: [`tests/`](https://github.com/24110049NguyenTaiPhuoc/ReportCloudComputing/tree/b6d0ae1a/reports/Week2_Report/order-queue-lab/tests)
* **Mã nguồn Tuần 3 (commit [`6d54bd8`](https://github.com/24110049NguyenTaiPhuoc/ReportCloudComputing/commit/6d54bd8), nhánh `Week-3`):**
  * Template hợp nhất & CI/CD: [`template.yaml`](https://github.com/24110049NguyenTaiPhuoc/ReportCloudComputing/blob/Week-3/Code/template.yaml), [`pipeline/pipeline.yaml`](https://github.com/24110049NguyenTaiPhuoc/ReportCloudComputing/blob/Week-3/Code/pipeline/pipeline.yaml), [`buildspec-test.yml`](https://github.com/24110049NguyenTaiPhuoc/ReportCloudComputing/blob/Week-3/Code/buildspec-test.yml), [`buildspec-deploy.yml`](https://github.com/24110049NguyenTaiPhuoc/ReportCloudComputing/blob/Week-3/Code/buildspec-deploy.yml), [`buildspec-integ.yml`](https://github.com/24110049NguyenTaiPhuoc/ReportCloudComputing/blob/Week-3/Code/buildspec-integ.yml)
  * Script & kiểm thử tích hợp: [`scripts/push_source.sh`](https://github.com/24110049NguyenTaiPhuoc/ReportCloudComputing/blob/Week-3/Code/scripts/push_source.sh), [`scripts/trigger_alarms.py`](https://github.com/24110049NguyenTaiPhuoc/ReportCloudComputing/blob/Week-3/Code/scripts/trigger_alarms.py), [`tests/integration/test_e2e.py`](https://github.com/24110049NguyenTaiPhuoc/ReportCloudComputing/blob/Week-3/Code/tests/integration/test_e2e.py)

## 4. Cảnh báo CloudWatch và giải thích ngưỡng

Hệ thống cấu hình tổng cộng **7 CloudWatch Alarms** (có tiền tố `orders-app-`), chia thành 3 nhóm cảnh báo bắt buộc:

* **2 alarm DLQ không rỗng:** `orders-app-dlq-standard-not-empty`, `orders-app-dlq-fifo-not-empty`
* **2 alarm Tuổi tin nhắn cũ nhất:** `orders-app-age-standard-high`, `orders-app-age-fifo-high`
* **3 alarm Lỗi Lambda:** `orders-app-lambda-errors-processor-standard`, `orders-app-lambda-errors-processor-fifo`, `orders-app-lambda-errors-producer`

| Nhóm Alarm | Chỉ số (Metric) | Chu kỳ / Thống kê | Ngưỡng | Giải thích cơ sở chọn ngưỡng |
| :--- | :--- | :--- | :---: | :--- |
| **DLQ không rỗng** | `ApproximateNumberOfMessagesVisible` (SQS DLQ) | 60 s / Maximum | `> 0` | Bất kỳ tin nhắn nào rơi vào DLQ đều là đơn hàng xử lý thất bại sau đủ 3 lần nhận và cần can thiệp kiểm tra ngay, không có "mức chấp nhận được". |
| **Tuổi tin nhắn cũ nhất** | `ApproximateAgeOfOldestMessage` (SQS chính) | 60 s / Maximum | `> 300 s` | Bằng `5 × VisibilityTimeout (60 s)`. Một đơn lỗi được thử lại tối đa 3 lần sẽ tồn tại khoảng `3 × 60 = 180 s` trước khi sang DLQ; đặt ngưỡng `300 s` cao hơn mức `180 s` giúp đơn lỗi thông thường **không** gây báo động giả, chỉ cảnh báo khi hàng đợi thật sự bị nghẽn hoặc consumer dừng hoạt động. |
| **Lỗi Lambda** | `Errors` (AWS/Lambda) | 60 s / Sum | `> 0` | Các hàm Lambda đều bắt lỗi có kiểm soát và không được phép crash; mọi ngoại lệ chưa được xử lý (`Errors > 0`) đều là sự cố bất thường cần cảnh báo lập tức. |

**Cấu hình chung cho cả 7 alarm:**
* Đặt `TreatMissingData = notBreaching` để tránh báo động giả khi hệ thống không có lưu lượng truy cập (không phát sinh datapoint).
* Cả `AlarmActions` và `OKActions` đều trỏ về SNS topic `orders-app-alerts` để gửi email cả khi cảnh báo kích hoạt (`ALARM`) lẫn khi hệ thống tự phục hồi (`OK`). Ngay sau khi deploy, cả 7 alarm đều đạt trạng thái `OK` và gửi đủ 7 email `INSUFFICIENT_DATA → OK` ([083628.png](https://github.com/24110049NguyenTaiPhuoc/ReportCloudComputing/blob/Week-3/Evidence_Week3/Screenshot%202026-12-22%20083628.png), [083738.png](https://github.com/24110049NguyenTaiPhuoc/ReportCloudComputing/blob/Week-3/Evidence_Week3/Screenshot%202026-12-22%20083738.png)).
* **Lưu ý kỹ thuật quan trọng:** Đơn hàng sai định dạng chỉ kích hoạt **alarm DLQ** mà **không** làm nổ **alarm Lambda Errors**, vì Processor báo lỗi riêng từng tin nhắn qua `batchItemFailures` chứ không crash. Để kiểm chứng alarm Errors, nhóm chủ động gửi đơn mô phỏng crash (`_simulate`) khi bật `AllowSimulation=true`, sau đó triển khai lại với `AllowSimulation=false`.

## 5. Kết quả kích hoạt cảnh báo (Alarms)

Nhóm sử dụng script `scripts/trigger_alarms.py` với các lệnh `dlq`, `errors`, `age`, `age-resume` ([091410.png](https://github.com/24110049NguyenTaiPhuoc/ReportCloudComputing/blob/Week-3/Evidence_Week3/Screenshot%202026-12-22%20091410.png)) để kiểm chứng thực tế cả 3 loại cảnh báo trên AWS:

* `dlq`: gửi 1 đơn sai định dạng vào Standard Queue; sau 3 lần nhận thất bại, tin nhắn chuyển vào DLQ và kích hoạt `dlq-standard-not-empty`.
* `errors`: gửi đơn có cờ `_simulate` crash (khi `AllowSimulation=true`) buộc Lambda ném ngoại lệ chưa xử lý, kích hoạt `lambda-errors-processor-standard`.
* `age` & `age-resume`: tạm tắt Event Source Mapping của Standard Processor, gửi 3 tin nhắn chờ quá 300 giây để kích hoạt `age-standard-high`, sau đó chạy `age-resume` để bật lại trigger.

| Alarm | Lịch sử chuyển trạng thái (UTC) | Giá trị kích hoạt | Bằng chứng (Console, CLI, Email SNS) |
| :--- | :--- | :--- | :--- |
| `orders-app-dlq-standard-not-empty` | `OK → ALARM` lúc **01:43:40** | Datapoint `1.0 > 0.0` (01:41:00 UTC) | CLI `describe-alarms` ([090725.png](https://github.com/24110049NguyenTaiPhuoc/ReportCloudComputing/blob/Week-3/Evidence_Week3/Screenshot%202026-12-22%20090725.png)), Email ALARM lúc 08:43 VN ([090856.png](https://github.com/24110049NguyenTaiPhuoc/ReportCloudComputing/blob/Week-3/Evidence_Week3/Screenshot%202026-12-22%20090856.png)), Console Alarms `In alarm` ([091657.png](https://github.com/24110049NguyenTaiPhuoc/ReportCloudComputing/blob/Week-3/Evidence_Week3/Screenshot%202026-12-22%20091657.png)) |
| `orders-app-lambda-errors-processor-standard` | `INSUFFICIENT_DATA → OK` (01:34:25); `OK → ALARM` (**01:39:25**); `ALARM → OK` (**01:42:25**) | Datapoint `1.0 > 0.0` (01:38:00 UTC) | Lịch sử alarm 3 dòng kèm Account/Date ([093121.png](https://github.com/24110049NguyenTaiPhuoc/ReportCloudComputing/blob/Week-3/Evidence_Week3/Screenshot%202026-12-22%20093121.png)), Email ALARM lúc 08:39 VN ([101503.png](https://github.com/24110049NguyenTaiPhuoc/ReportCloudComputing/blob/Week-3/Evidence_Week3/Screenshot%202026-12-22%20101503.png)), Email hồi phục OK lúc 08:42 VN ([094311.png](https://github.com/24110049NguyenTaiPhuoc/ReportCloudComputing/blob/Week-3/Evidence_Week3/Screenshot%202026-12-22%20094311.png)) |
| `orders-app-age-standard-high` | `INSUFFICIENT_DATA → OK` (01:34:18); `OK → ALARM` (**03:09:18**) | Datapoint **`335.0 > 300.0`** (03:07:00 UTC) | Lịch sử alarm + xác nhận 3 tin nhắn chờ ([101110.png](https://github.com/24110049NguyenTaiPhuoc/ReportCloudComputing/blob/Week-3/Evidence_Week3/Screenshot%202026-12-22%20101110.png)), Email ALARM lúc 10:09 VN ([100955.png](https://github.com/24110049NguyenTaiPhuoc/ReportCloudComputing/blob/Week-3/Evidence_Week3/Screenshot%202026-12-22%20100955.png)), Console Alarms hiển thị `2 In alarm`, `5 OK` ([101352.png](https://github.com/24110049NguyenTaiPhuoc/ReportCloudComputing/blob/Week-3/Evidence_Week3/Screenshot%202026-12-22%20101352.png)) |
| **Phục hồi sau kiểm thử `age`** | Chạy `age-resume` | Cả 2 trigger Standard & FIFO trở lại `Enabled` | CLI `list-event-source-mappings` ([101413.png](https://github.com/24110049NguyenTaiPhuoc/ReportCloudComputing/blob/Week-3/Evidence_Week3/Screenshot%202026-12-22%20101413.png)) |

## 6. Dashboard giám sát (`orders-app-overview`)

Dashboard CloudWatch `orders-app-overview` ([092833.png](https://github.com/24110049NguyenTaiPhuoc/ReportCloudComputing/blob/Week-3/Evidence_Week3/Screenshot%202026-12-22%20092833.png), [092852.png](https://github.com/24110049NguyenTaiPhuoc/ReportCloudComputing/blob/Week-3/Evidence_Week3/Screenshot%202026-12-22%20092852.png)) tập trung 5 nhóm biểu đồ theo dõi toàn trình luồng xử lý:

* **Độ dài hàng đợi chính (`orders-app-standard`, `orders-app-fifo.fifo`):** Theo dõi số lượng tin nhắn đang tồn đọng; ở trạng thái bình thường đường biểu đồ nằm sát mức `0`.
* **Độ dài DLQ (`orders-app-standard-dlq`, `orders-app-fifo-dlq.fifo`):** Đường `orders-app-standard-dlq` tăng theo bậc thang tương ứng với các lượt thử nghiệm bơm đơn lỗi.
* **Age of oldest message (s):** Thể hiện tuổi tin nhắn cũ nhất trong hàng đợi; các đỉnh ~3 phút (~180 giây) xuất hiện khi đơn lỗi trải qua 3 lần retry, nằm dưới ngưỡng cảnh báo 300 giây.
* **Processor errors / invocations:** Theo dõi số lượt gọi hàm (`Invocations`) và số lỗi chưa xử lý (`Errors`) của cả Standard và FIFO Processor; đường `Errors` chỉ xuất hiện đúng thời điểm nhóm chạy lệnh mô phỏng crash.
* **Concurrent executions (limit 10):** Giám sát mức thực thi đồng thời của 3 hàm Lambda (`processor-standard`, `processor-fifo`, `producer`), mức đồng thời thực tế thấp, nằm xa giới hạn 10 của AWS Learner Lab.

## 7. Kiểm tra bảo mật và gắn nhãn

| Hạng mục kiểm tra | Kết quả thực tế | Bằng chứng |
| :--- | :--- | :--- |
| **Không tạo tài nguyên IAM** | `grep -c "AWS::IAM" template.yaml` trả về **`0`**; toàn bộ Lambda dùng `LabRole` có sẵn | [091732.png](https://github.com/24110049NguyenTaiPhuoc/ReportCloudComputing/blob/Week-3/Evidence_Week3/Screenshot%202026-12-22%20091732.png) |
| **Chặn truy cập công khai S3 Artifact Bucket** | Cả 4 cờ `BlockPublicAcls`, `IgnorePublicAcls`, `BlockPublicPolicy`, `RestrictPublicBuckets` đều bằng `true` | [091732.png](https://github.com/24110049NguyenTaiPhuoc/ReportCloudComputing/blob/Week-3/Evidence_Week3/Screenshot%202026-12-22%20091732.png) |
| **Mã hóa bảng DynamoDB** | Trạng thái `ACTIVE`, thuộc tính `SSEDescription` là `null` (sử dụng mã hóa mặc định của DynamoDB bằng khóa do AWS sở hữu, không tạo khóa KMS riêng) | [091732.png](https://github.com/24110049NguyenTaiPhuoc/ReportCloudComputing/blob/Week-3/Evidence_Week3/Screenshot%202026-12-22%20091732.png) |
| **Tắt chức năng mô phỏng lỗi** | Lần triển khai cuối cùng của stack `orders-app` đã đặt `AllowSimulation = false` | [093312.png](https://github.com/24110049NguyenTaiPhuoc/ReportCloudComputing/blob/Week-3/Evidence_Week3/Screenshot%202026-12-22%20093312.png) |
| **Gắn nhãn (Tagging)** | Template có tham số `ProjectTag=order-queue-lab` và `OwnerTag=24110049` dùng để gắn nhãn tài nguyên | [094430.png](https://github.com/24110049NguyenTaiPhuoc/ReportCloudComputing/blob/Week-3/Evidence_Week3/Screenshot%202026-12-22%20094430.png) |

## 8. Kiểm thử tự động và CI/CD

### 8.1 Kết quả kiểm thử tự động trên CloudShell ([090532.png](https://github.com/24110049NguyenTaiPhuoc/ReportCloudComputing/blob/Week-3/Evidence_Week3/Screenshot%202026-12-22%20090532.png))

| Phép thử | Lệnh thực thi | Kết quả |
| :--- | :--- | :--- |
| Kiểm tra cú pháp template | `cfn-lint template.yaml` | Không báo lỗi |
| Unit test cục bộ (`pytest` + `moto`) | `python3 -m pytest tests/unit -q` | **`11 passed in 1.45s`** |
| Integration test produce/consume thật trên `orders-app` | `STACK_NAME=orders-app python3 -m pytest tests/integration -q` | **`5 passed in 257.39s (0:04:17)`** |

### 8.2 Hiện trạng CI/CD trên AWS Learner Lab ([092757.png](https://github.com/24110049NguyenTaiPhuoc/ReportCloudComputing/blob/Week-3/Evidence_Week3/Screenshot%202026-12-22%20092757.png))

* Nhóm đã viết đầy đủ cấu hình CI/CD trong repo gồm `pipeline/pipeline.yaml` (CodePipeline 4 giai đoạn: Source → Test → Deploy → Integration test sử dụng CodeBuild) và 3 tệp `buildspec-test.yml`, `buildspec-deploy.yml`, `buildspec-integ.yml`.
* Khi triển khai stack `orders-pipeline` trên Learner Lab, CloudFormation báo lỗi `CREATE_FAILED` ở cả 3 CodeBuild project (`TestProject`, `DeployProject`, `IntegProject`) với thông báo từ chối tường minh: *`is not authorized to perform: codebuild:CreateProject ... with an explicit deny in an identity-based policy: arn:aws:iam::389378791079:policy/Pvoclabs2 (Service: CodeBuild, Status Code: 403, HandlerErrorCode: AccessDenied)`*. Đây là giới hạn cứng của môi trường AWS Learner Lab mà sinh viên không có quyền gỡ bỏ.
* Do stack rơi vào `ROLLBACK_FAILED`, nhóm đã xóa sạch stack `orders-pipeline` (xóa 2 lần, lần thứ hai dùng `--retain-resources` cho 3 project chưa tạo được).
* **Phương án thay thế đã thực hiện:** Nhóm chạy thủ công đầy đủ đúng chuỗi bước của pipeline ngay trong AWS CloudShell (`cfn-lint` → `pytest tests/unit` → `deploy orders-app` → `pytest tests/integration`), đạt kết quả như bảng 8.1. Do đó, yêu cầu nâng cao số 4 hiện đáp ứng một phần (hoàn thiện template tham số hóa + bộ test produce/consume tự động; mã nguồn CodePipeline/CodeBuild vẫn lưu đầy đủ trong repo để sẵn sàng triển khai trên tài khoản AWS không bị chặn `codebuild:CreateProject`).

## 9. Khó khăn và cách giải quyết

1. **CodeBuild bị chặn bởi policy `Pvoclabs2` trên Learner Lab:** Không thể khởi tạo stack `orders-pipeline` (lỗi 403 Explicit Deny).
   * *Cách giải quyết:* Ghi nhận bằng chứng lỗi ([092757.png](https://github.com/24110049NguyenTaiPhuoc/ReportCloudComputing/blob/Week-3/Evidence_Week3/Screenshot%202026-12-22%20092757.png)), xóa sạch stack lỗi, giữ mã nguồn pipeline trong repo và chạy tay đầy đủ các bước kiểm thử/triển khai tương đương trong CloudShell.
2. **Alarm `age-standard-high` không nổ trong 2 lần thử đầu:** Lần 1 (~09:14) bật lại consumer quá sớm (~3 phút, chưa vượt ngưỡng 300 s); lần 2 (~09:50) gửi 3 tin nhắn ngay khi trigger chưa kịp chuyển hẳn sang `Disabled` nên Lambda đã tiêu thụ hết.
   * *Cách giải quyết:* Ở lần 3, chờ xác nhận trigger đã chuyển hẳn sang `Disabled` mới gửi 3 tin nhắn và kiểm tra hàng đợi có đủ 3 tin trước khi tính giờ; alarm nổ đúng kỳ vọng lúc 10:09 VN (`03:09:18 UTC`, `335.0 > 300.0`).
3. **Alarm `Lambda Errors` không nổ khi gửi đơn sai định dạng:** Do cơ chế `batchItemFailures` xử lý lỗi ở mức từng tin nhắn và đẩy sang DLQ mà không làm crash Lambda.
   * *Cách giải quyết:* Tạm bật `AllowSimulation=true` để gửi đơn mô phỏng crash kiểm chứng alarm, sau đó triển khai lại với `AllowSimulation=false`.
4. **Nhấn `Ctrl+C` khi đang chạy `deploy.sh` trên CloudShell:** Chỉ dừng tiến trình theo dõi ở terminal, tiến trình cập nhật stack trên CloudFormation vẫn tiếp tục chạy ngầm.
   * *Cách giải quyết:* Kiểm tra trạng thái hoàn tất của stack trên CloudFormation rồi chạy lại lệnh triển khai với `AllowSimulation=false`.
5. **Trigger Lambda tự chuyển `Disabled` sau khi khởi động lại phiên Learner Lab:**
   * *Cách giải quyết:* Luôn kiểm tra `list-event-source-mappings` trước mỗi đợt kiểm thử và chạy `age-resume` ngay sau khi hoàn tất bài test `age`.
6. **Sai khác cú pháp AWS CLI & môi trường virtualenv trên CloudShell:** `describe-alarms` dùng `--alarm-names` (số nhiều) trong khi `describe-alarm-history` dùng `--alarm-name` (số ít); `pip install` không dùng được cờ `--user`.
   * *Cách giải quyết:* Tra cứu đúng tên tham số CLI và cài đặt thư viện trực tiếp bằng `pip install -r requirements-dev.txt`.
7. **Lỗi quyền thực thi `deploy.sh: Permission denied`:**
   * *Cách giải quyết:* Cấp quyền bằng `chmod +x scripts/*.sh` hoặc gọi trực tiếp qua `bash scripts/deploy.sh`.
8. **Thư mục làm việc trên CloudShell (`~/order-queue-lab`) không khởi tạo sẵn Git:**
   * *Cách giải quyết:* Nén mã nguồn từ CloudShell tải về máy cục bộ rồi đưa vào repo GitHub để commit có kiểm soát.
9. **Nhận 7 email `INSUFFICIENT_DATA → OK` ngay sau khi deploy:**
   * *Cách giải quyết:* Xác nhận đây là hành vi bình thường khi alarm mới tạo lần đầu chuyển từ chưa có dữ liệu sang trạng thái `OK` nhờ cấu hình `TreatMissingData = notBreaching`.

## 10. Danh mục hình minh họa (23 ảnh bằng chứng ngày 22/12/2026)

| Hình | Nội dung | File ảnh |
| :---: | :--- | :--- |
| 1 | Xác nhận đăng ký nhận thông báo SNS (`orders-app-alerts`) | [Screenshot 2026-12-22 083335.png](https://github.com/24110049NguyenTaiPhuoc/ReportCloudComputing/blob/Week-3/Evidence_Week3/Screenshot%202026-12-22%20083335.png) |
| 2 | Triển khai thành công stack `orders-app` và danh sách Outputs | [Screenshot 2026-12-22 083528.png](https://github.com/24110049NguyenTaiPhuoc/ReportCloudComputing/blob/Week-3/Evidence_Week3/Screenshot%202026-12-22%20083528.png) |
| 3 | Hộp thư Gmail nhận đủ 7 email `OK` sau khi deploy | [Screenshot 2026-12-22 083628.png](https://github.com/24110049NguyenTaiPhuoc/ReportCloudComputing/blob/Week-3/Evidence_Week3/Screenshot%202026-12-22%20083628.png) |
| 4 | Kiểm tra SNS subscription và cả 7 CloudWatch Alarms đều ở trạng thái `OK` | [Screenshot 2026-12-22 083738.png](https://github.com/24110049NguyenTaiPhuoc/ReportCloudComputing/blob/Week-3/Evidence_Week3/Screenshot%202026-12-22%20083738.png) |
| 5 | Kết quả `cfn-lint`, Unit test (`11 passed in 1.45s`) và Integration test (`5 passed in 257.39s`) | [Screenshot 2026-12-22 090532.png](https://github.com/24110049NguyenTaiPhuoc/ReportCloudComputing/blob/Week-3/Evidence_Week3/Screenshot%202026-12-22%20090532.png) |
| 6 | CLI `describe-alarms` ghi nhận `orders-app-dlq-standard-not-empty` chuyển `ALARM` | [Screenshot 2026-12-22 090725.png](https://github.com/24110049NguyenTaiPhuoc/ReportCloudComputing/blob/Week-3/Evidence_Week3/Screenshot%202026-12-22%20090725.png) |
| 7 | Email SNS cảnh báo `ALARM: orders-app-dlq-standard-not-empty` (01:43:40 UTC) | [Screenshot 2026-12-22 090856.png](https://github.com/24110049NguyenTaiPhuoc/ReportCloudComputing/blob/Week-3/Evidence_Week3/Screenshot%202026-12-22%20090856.png) |
| 8 | Chạy script `trigger_alarms.py` kích hoạt `dlq`, `errors`, `age` | [Screenshot 2026-12-22 091410.png](https://github.com/24110049NguyenTaiPhuoc/ReportCloudComputing/blob/Week-3/Evidence_Week3/Screenshot%202026-12-22%20091410.png) |
| 9 | Trang CloudWatch Alarms hiển thị `orders-app-dlq-standard-not-empty` ở trạng thái `In alarm` | [Screenshot 2026-12-22 091657.png](https://github.com/24110049NguyenTaiPhuoc/ReportCloudComputing/blob/Week-3/Evidence_Week3/Screenshot%202026-12-22%20091657.png) |
| 10 | Kiểm tra bảo mật (`AWS::IAM = 0`, S3 Public Access Block = `true`, DynamoDB `SSEDescription = null`) | [Screenshot 2026-12-22 091732.png](https://github.com/24110049NguyenTaiPhuoc/ReportCloudComputing/blob/Week-3/Evidence_Week3/Screenshot%202026-12-22%20091732.png) |
| 11 | Lỗi `CREATE_FAILED` trên stack `orders-pipeline` do `Pvoclabs2` chặn `codebuild:CreateProject` (403) | [Screenshot 2026-12-22 092757.png](https://github.com/24110049NguyenTaiPhuoc/ReportCloudComputing/blob/Week-3/Evidence_Week3/Screenshot%202026-12-22%20092757.png) |
| 12 | CloudWatch Dashboard `orders-app-overview` (Hàng đợi, DLQ, Tuổi tin nhắn, Processor) | [Screenshot 2026-12-22 092833.png](https://github.com/24110049NguyenTaiPhuoc/ReportCloudComputing/blob/Week-3/Evidence_Week3/Screenshot%202026-12-22%20092833.png) |
| 13 | CloudWatch Dashboard `orders-app-overview` (Tuổi tin nhắn, Processor, Concurrent executions limit 10) | [Screenshot 2026-12-22 092852.png](https://github.com/24110049NguyenTaiPhuoc/ReportCloudComputing/blob/Week-3/Evidence_Week3/Screenshot%202026-12-22%20092852.png) |
| 14 | Lịch sử trạng thái của `orders-app-lambda-errors-processor-standard` (3 mốc UTC) | [Screenshot 2026-12-22 093121.png](https://github.com/24110049NguyenTaiPhuoc/ReportCloudComputing/blob/Week-3/Evidence_Week3/Screenshot%202026-12-22%20093121.png) |
| 15 | Xác nhận tham số `AllowSimulation = false` trên stack `orders-app` | [Screenshot 2026-12-22 093312.png](https://github.com/24110049NguyenTaiPhuoc/ReportCloudComputing/blob/Week-3/Evidence_Week3/Screenshot%202026-12-22%20093312.png) |
| 16 | Email SNS báo hồi phục `OK: orders-app-lambda-errors-processor-standard` (01:42:25 UTC) | [Screenshot 2026-12-22 094311.png](https://github.com/24110049NguyenTaiPhuoc/ReportCloudComputing/blob/Week-3/Evidence_Week3/Screenshot%202026-12-22%20094311.png) |
| 17 | Danh sách toàn bộ tài nguyên trong stack `orders-app` (`CREATE_COMPLETE` / `UPDATE_COMPLETE`) | [Screenshot 2026-12-22 094351.png](https://github.com/24110049NguyenTaiPhuoc/ReportCloudComputing/blob/Week-3/Evidence_Week3/Screenshot%202026-12-22%20094351.png) |
| 18 | Danh sách tham số mặc định và tag của `template.yaml` | [Screenshot 2026-12-22 094430.png](https://github.com/24110049NguyenTaiPhuoc/ReportCloudComputing/blob/Week-3/Evidence_Week3/Screenshot%202026-12-22%20094430.png) |
| 19 | Email SNS cảnh báo `ALARM: orders-app-age-standard-high` (03:09:18 UTC, `335.0 > 300.0`) | [Screenshot 2026-12-22 100955.png](https://github.com/24110049NguyenTaiPhuoc/ReportCloudComputing/blob/Week-3/Evidence_Week3/Screenshot%202026-12-22%20100955.png) |
| 20 | Xác nhận 3 tin nhắn chờ trong hàng đợi và lịch sử `OK → ALARM` của `orders-app-age-standard-high` | [Screenshot 2026-12-22 101110.png](https://github.com/24110049NguyenTaiPhuoc/ReportCloudComputing/blob/Week-3/Evidence_Week3/Screenshot%202026-12-22%20101110.png) |
| 21 | Trang CloudWatch Alarms hiển thị 2 alarm `In alarm` (`age-standard-high`, `dlq-standard-not-empty`) và 5 `OK` | [Screenshot 2026-12-22 101352.png](https://github.com/24110049NguyenTaiPhuoc/ReportCloudComputing/blob/Week-3/Evidence_Week3/Screenshot%202026-12-22%20101352.png) |
| 22 | Chạy `age-resume` và xác nhận cả 2 trigger Standard & FIFO trở lại trạng thái `Enabled` | [Screenshot 2026-12-22 101413.png](https://github.com/24110049NguyenTaiPhuoc/ReportCloudComputing/blob/Week-3/Evidence_Week3/Screenshot%202026-12-22%20101413.png) |
| 23 | Email SNS cảnh báo `ALARM: orders-app-lambda-errors-processor-standard` (01:39:25 UTC, `1.0 > 0.0`) | [Screenshot 2026-12-22 101503.png](https://github.com/24110049NguyenTaiPhuoc/ReportCloudComputing/blob/Week-3/Evidence_Week3/Screenshot%202026-12-22%20101503.png) |

## 11. Kế hoạch tuần 4 (26/12/2026 – 01/01/2027)

| Sinh viên (MSSV) | Công việc dự kiến |
| :--- | :--- |
| 24110049<br>Nguyễn Tài Phước | Chạy kiểm thử tải quy mô lớn (≥ 500 đơn / 10 phút) cho cả SQS Standard và SQS FIFO; thu thập throughput, độ trễ p50/p95, số tin nhắn DLQ và chi phí thực tế<br>Dọn dẹp toàn bộ tài nguyên trên AWS Learner Lab sau khi hoàn tất kiểm thử (`scripts/cleanup.py`) |
| 24110304<br>Đặng Nhật Phúc | Phân tích so sánh chi phí và độ trễ giữa SQS Standard và SQS FIFO cho khối lượng công việc thực tế<br>Đề xuất cấu hình `BatchSize` và `MaximumConcurrency` tối ưu trong giới hạn 10 Lambda; tổng hợp báo cáo cuối kỳ |
| Cả hai | Quay video demo hệ thống (≤ 10 phút), hoàn thiện sơ đồ kiến trúc cuối kỳ và nộp đầy đủ mã nguồn, báo cáo, bằng chứng lên GitHub |

---

## Phụ lục A. Nhật ký công việc (Worklog – giờ làm thực tế từng ngày)

### 24110049 – Nguyễn Tài Phước

| Ngày | Công việc thực hiện | Số giờ | Dịch vụ AWS | Bằng chứng | Vấn đề và cách giải quyết |
| :---: | :--- | :---: | :--- | :--- | :--- |
| 22/12 | Triển khai stack `orders-app`, xác nhận SNS, chạy `cfn-lint`, unit test & integration test, kích hoạt 3 nhóm alarm, kiểm tra bảo mật, thử triển khai CI/CD và chụp 23 ảnh bằng chứng | 5 | CloudFormation, SQS, Lambda, DynamoDB, API Gateway, CloudWatch, SNS, S3, CodeBuild | `Evidence_Week3/` (23 ảnh) | CodeBuild bị chặn bởi `Pvoclabs2` (chạy tay bước tương đương); alarm `age` cần chờ trigger `Disabled` hẳn mới gửi tin |
| 25/12 | Push mã nguồn và ảnh lên nhánh `Week-3`, cập nhật, chỉnh sửa nội dung còn thiếu, sai sót trước khi nộp | 3 | Không | Commit `edba817` (ảnh), `6d54bd8` (mã nguồn) | Không |

### 24110304 – Đặng Nhật Phúc

| Ngày | Công việc thực hiện | Số giờ | Dịch vụ AWS | Bằng chứng | Vấn đề và cách giải quyết |
| :---: | :--- | :---: | :--- | :--- | :--- |
| 22/12 | Đọc hiểu `template.yaml`, script `trigger_alarms.py` và bộ kiểm thử tích hợp | 3 | Không | Ghi chú đọc hiểu mã nguồn | Không |
| 24/12 | Đối chiếu số liệu 23 ảnh trong `Evidence_Week3/`, viết giải thích ngưỡng alarm và hoàn thiện báo cáo `reports/week3_report.md` | 5 | Không | `reports/week3_report.md` | Đối chiếu đúng từng mốc giờ UTC |

---

## Phụ lục B. Khai báo sử dụng AI

Nhóm có sử dụng Claude (Anthropic).

* **Phần có AI hỗ trợ:** soạn `template.yaml`, script `trigger_alarms.py`, bộ test tích hợp `test_e2e.py`, cấu hình pipeline và buildspec, các tài liệu trong `docs/`, hướng dẫn thao tác và gợi ý khung báo cáo.
* **Phần nhóm tự làm:** triển khai trên AWS Learner Lab, kích hoạt từng alarm, gỡ lỗi (CodeBuild bị chặn, alarm Age phải thử 3 lần), chụp ảnh bằng chứng, đối chiếu số liệu với ảnh.
* Mỗi thành viên có thể giải thích mã nguồn và cấu hình khi vấn đáp.
