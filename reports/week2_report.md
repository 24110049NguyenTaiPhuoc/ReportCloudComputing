# Báo cáo tuần 2/4 – Cài đặt tính năng cốt lõi

* **Nhóm:** 24110049 – Nguyễn Tài Phước (Trưởng nhóm); 24110304 – Đặng Nhật Phúc

* **GVHD:** Huỳnh Xuân Phụng

* **Repo:** `[link repo]`, nhánh `Week2`

* **Môi trường triển khai:** AWS Learner Lab, Region `us-east-1`, sử dụng `LabRole`

## 1. Mục tiêu tuần 2

Triển khai và kiểm thử từng thành phần cốt lõi của hệ thống xử lý đơn hàng bất đồng bộ trên AWS (stack `orders-core` từ `template-core.yaml`), bao gồm:

* Hàng đợi **SQS Standard** và **SQS FIFO**, mỗi hàng đợi gắn kèm **Dead Letter Queue (DLQ)** với `maxReceiveCount = 3`.

* Bảng **DynamoDB** (`orders-core-orders`) có khóa chính `orderId` hỗ trợ ghi có điều kiện (**idempotent**).

* Các hàm **Lambda** (Producer và Processor) tuân thủ giới hạn tối đa 10 Lambda chạy đồng thời của AWS Learner Lab; Processor báo lỗi riêng từng tin nhắn qua `ReportBatchItemFailures`.

* Kiểm chứng khả năng xử lý an toàn tối thiểu 10 đơn hàng sai định dạng (thực tế thử nghiệm 14 kịch bản lỗi) chuyển sang DLQ mà consumer không bị crash (`Lambda Errors = 0.0`).

## 2. Phân công

| Thành viên | Vai trò | Công việc chính trong Tuần 2 | 
| ----- | ----- | ----- | 
| **24110049** – Nguyễn Tài Phước | Trưởng nhóm | Triển khai hạ tầng AWS (`orders-core`), chạy các kịch bản kiểm thử trên CloudShell, gỡ lỗi và chụp ảnh bằng chứng | 
| **24110304** – Đặng Nhật Phúc | `[Điền vai trò, VD: Thành viên – Kiểm thử & Tài liệu]` | `[Điền công việc thực tế, VD: Đọc hiểu mã nguồn/template, chạy unit test cục bộ, đối chiếu ảnh bằng chứng và viết báo cáo tuần 2]` | 

## 3. Kiến trúc triển khai

Luồng xử lý đơn hàng được thiết kế theo mô hình bất đồng bộ qua hàng đợi:

`Client / Script` $\rightarrow$ `HTTP API Gateway (POST /orders?queue=standard|fifo)` $\rightarrow$ `Producer Lambda` $\rightarrow$ `SQS (Standard / FIFO)` $\rightarrow$ `Processor Lambda` $\rightarrow$ `DynamoDB (orders-core-orders)`

* **Xác thực hai lớp (Defence in depth):** Producer Lambda kiểm tra nhanh dữ liệu đầu vào tại tầng API (trả về HTTP `400` nếu JSON hỏng hoặc thiếu `customerId`/`items`, trả về HTTP `202` kèm `orderId` nếu hợp lệ). Processor Lambda tiếp tục kiểm tra chặt chẽ kiểu dữ liệu và ràng buộc từng trường trước khi lưu.

* **Xử lý lỗi & DLQ (`batchItemFailures`):** Khi gặp đơn hàng sai định dạng (`InvalidOrder`) hoặc lỗi tạm thời (`TransientError`), Processor ghi log cảnh báo và trả về danh sách `batchItemFailures` chỉ chứa `messageId` bị lỗi thay vì ném ngoại lệ làm crash cả batch. SQS tự động thử lại tối đa 3 lần (`maxReceiveCount = 3`, `VisibilityTimeout = 60` giây) trước khi chuyển tin nhắn hỏng sang DLQ; chỉ số `Lambda Errors` vẫn giữ ở mức `0.0`.

* **Chống ghi trùng (Idempotency):** Processor dùng lệnh `put_item` kèm điều kiện `ConditionExpression="attribute_not_exists(orderId)"`. Nếu đơn hàng bị gửi trùng, DynamoDB trả về `ConditionalCheckFailedException`, hàm bắt lỗi này và đánh dấu `"duplicate"` để SQS xóa tin nhắn mà không tạo bản ghi trùng lặp.

* **Đảm bảo thứ tự trên FIFO:** Producer gán `MessageGroupId = customerId` và `MessageDeduplicationId = orderId`. Khi một tin nhắn trong nhóm FIFO bị lỗi, Processor chủ động chặn các tin nhắn phía sau cùng `MessageGroupId` trong batch (`blocked_groups`) để bảo toàn thứ tự cho tới khi tin nhắn lỗi được đưa sang DLQ.

* **Ngân sách đồng thời (giới hạn** $\le 10$ **Lambda của Learner Lab):** Không dùng Reserved Concurrency mà giới hạn trực tiếp trên Event Source Mapping: **Standard Processor (4) + FIFO Processor (4) + Producer (\~2)** $\le 10$.

## 4. Cấu hình đã triển khai

Stack `orders-core` được đóng gói bằng SAM/CloudFormation (`template-core.yaml`), triển khai đủ **16 tài nguyên** với trạng thái `CREATE_COMPLETE`, gắn đầy đủ tag `Project=order-queue-lab` và `Owner=24110049`:

| Thành phần | Cấu hình chi tiết | Bằng chứng (File ảnh) | 
| ----- | ----- | ----- | 
| **CloudFormation Stack** | Stack `orders-core` (`CREATE_COMPLETE`): 4 hàng đợi SQS, 1 bảng DynamoDB, 3 hàm Lambda, 2 EventSourceMapping, HTTP API + Stage + Permission, 3 CloudWatch Log Groups (retention 7 ngày) | `Screenshot 2026-12-16 101918.png` | 
| **Amazon SQS** | 2 hàng đợi chính (`orders-core-standard`, `orders-core-fifo.fifo`) và 2 DLQ tương ứng (`orders-core-standard-dlq`, `orders-core-fifo-dlq.fifo`); `maxReceiveCount = 3`, `VisibilityTimeout = 60` giây, lưu giữ DLQ 14 ngày | `Screenshot 2026-12-16 102007.png`, `Screenshot 2026-12-09 110321.png` | 
| **Amazon DynamoDB** | Bảng `orders-core-orders`, trạng thái `ACTIVE`, chế độ `PAY_PER_REQUEST` (on-demand), khóa chính `orderId` (`HASH`, kiểu `String`), bật TTL (`ttl`) | `Screenshot 2026-12-16 102043.png`, `Screenshot 2026-12-09 103948.png` | 
| **AWS Lambda & Trigger** | Runtime `python3.12` (`arm64`), dùng `LabRole`. Producer: 128 MB, timeout 10s. Standard & FIFO Processor: 256 MB, timeout 10s; Trigger trạng thái `Enabled`, `BatchSize = 10`, `MaximumConcurrency = 4`, bật `ReportBatchItemFailures` (Standard có `MaximumBatchingWindowInSeconds = 1`, FIFO không dùng batching window) | `Screenshot 2026-12-16 102129.png`, `Screenshot 2026-12-16 102246.png` | 

## 5. Kết quả kiểm thử

| Hạng mục kiểm thử | Kết quả thực tế | Bằng chứng (File ảnh) | 
| ----- | ----- | ----- | 
| **Unit test cục bộ** (`pytest` + `moto`) | `11 passed in 2.29s` (8 test cho Processor, 3 test cho Producer) | `Screenshot 2026-12-16 091502.png` | 
| **API Gateway + Producer (đơn hợp lệ)** | `POST /orders?queue=standard` trả về `HTTP 202` kèm `orderId` và `messageId` | `Screenshot 2026-12-16 091531.png` | 
| **API Gateway + Producer (body rác)** | `POST /orders` với body `'xxx'` bị từ chối với `HTTP 400` (`body is not valid JSON`) | `Screenshot 2026-12-16 091558.png` | 
| **Idempotency (chống ghi trùng)** | Gửi 1 đơn hàng 3 lần liên tiếp $\rightarrow$ chỉ tạo duy nhất `1` bản ghi trong DynamoDB ở cả Standard và FIFO | `Screenshot 2026-12-16 095848.png` | 
| **Message-driven Retry (`demo_retry.py`)** | Đơn A lưu thành công ở lần nhận thứ 3 (`A stored=True receiveCount=3`); đơn B không khôi phục (`B stored: False`) và được đẩy sang DLQ | `Screenshot 2026-12-16 093217.png` | 
| **14 đơn sai định dạng vào FIFO** | DLQ nhận đủ `+14/14` đơn lỗi, DynamoDB lưu đủ `10/10` đơn hợp lệ, `Lambda Errors = 0.0` | `Screenshot 2026-12-16 093631.png` | 
| **14 đơn sai định dạng vào Standard** | DLQ nhận đủ `+14/14` đơn lỗi, DynamoDB lưu đủ `10/10` đơn hợp lệ, `Lambda Errors = 0.0` | `Screenshot 2026-12-16 101048.png` | 
| **CloudWatch Metric `Lambda Errors`** | Đạt `0.0` cho cả `orders-core-processor-standard` và `orders-core-processor-fifo` trong 3 giờ gần nhất | `Screenshot 2026-12-16 102246.png` | 
| **Kiểm tra Console & Logs (ngày 09/12)** | DynamoDB có đơn hàng đã lưu; SQS đủ 4 hàng đợi (DLQ có 14 tin nhắn FIFO và 15 tin nhắn Standard); CloudWatch Logs ghi rõ sự kiện `[WARNING] invalid_order` kèm lý do lỗi | `Screenshot 2026-12-09 103948.png`, `Screenshot 2026-12-09 110321.png`, `Screenshot 2026-12-09 110658.png` | 

**Kết quả tải thử nhẹ (Smoke test ngày 09/12):** Gửi 30 đơn hàng trong 30 giây qua API (`loadtest.py`), kết quả `accepted = 30`, `failed = 0`, độ trễ API đạt `p50 = 55.4 ms` và `p95 = 76.3 ms`. *(Đây chỉ là bài thử nhẹ kiểm tra thông suốt luồng; bài kiểm thử tải quy mô* $\ge 500$ *đơn trong 10 phút sẽ được thực hiện ở tuần 3–4).*

## 6. Khó khăn và cách giải quyết

1. **Lỗi triển khai Event Source Mapping cho SQS FIFO:** CloudFormation báo lỗi `Batching window ... only supported with Provisioned mode`.

   * *Cách giải quyết:* Gỡ tham số `MaximumBatchingWindowInSeconds` khỏi `FifoMapping` trong `template-core.yaml`, chỉ giữ lại cho `StandardMapping`.

2. **Trigger Lambda tự chuyển sang trạng thái `Disabled` sau khi khởi động lại phiên Learner Lab:** Đơn hàng gửi vào hàng đợi không được xử lý (test idempotency báo `0 (expected 1)`, retry không chạy).

   * *Cách giải quyết:* Bật lại trigger bằng lệnh AWS CLI `aws lambda update-event-source-mapping --enabled` và thêm bước kiểm tra `State = Enabled` trước mỗi lần chạy kiểm thử/demo.

3. **Script `demo_malformed.py` in kết quả `0/14` dù DLQ đã nhận đủ 14 đơn:** Nguyên nhân do thuộc tính `ApproximateNumberOfMessages` của SQS có tính nhất quán cuối cùng nên lần đọc cuối bị lệch.

   * *Cách giải quyết:* Tái sử dụng giá trị đo được ở vòng lặp cuối cùng thay vì gọi API đọc lại thêm lần nữa.

4. **Phiên làm việc AWS Learner Lab bị gián đoạn với lỗi `voc-cancel-cred`:**

   * *Cách giải quyết:* Khởi động lại phiên Lab và mở lại AWS Console mới để làm mới thông tin xác thực tạm thời.

5. **Lỗi cài đặt thư viện Python trong AWS CloudShell:** CloudShell chạy trong môi trường virtualenv nên không hỗ trợ cờ `--user`.

   * *Cách giải quyết:* Cài đặt trực tiếp bằng lệnh `pip install -r requirements-dev.txt` (không dùng `--user`).

## 7. Worklog (Phụ lục A – Giờ làm việc thực tế)

### 24110049 – Nguyễn Tài Phước

| Ngày | Công việc thực hiện | Số giờ | Dịch vụ AWS | Bằng chứng | Vấn đề và cách giải quyết | 
| ----- | ----- | ----- | ----- | ----- | ----- | 
| `09/12` | `[Điền công việc ngày 09/12]` | `[Giờ thật]` | `CloudFormation, SQS, Lambda, DynamoDB, API Gateway` | `Screenshot 2026-12-09 ...` | `[Điền vấn đề nếu có]` | 
| `16/12` | `[Điền công việc ngày 16/12]` | `[Giờ thật]` | `CloudShell, SQS, Lambda, DynamoDB, CloudWatch` | `Screenshot 2026-12-16 ...` | `[Điền vấn đề nếu có]` | 

### 24110304 – Đặng Nhật Phúc

| Ngày | Công việc thực hiện | Số giờ | Dịch vụ AWS | Bằng chứng | Vấn đề và cách giải quyết | 
| ----- | ----- | ----- | ----- | ----- | ----- | 
| `[dd/mm]` | `[Điền công việc thực tế: đọc code/template, chạy pytest cục bộ...]` | `[Giờ thật]` | `[Không / Local moto]` | `[Bằng chứng nếu có]` | `[Không / Vấn đề gặp phải]` | 
| `[dd/mm]` | `[Điền công việc thực tế: đối chiếu ảnh bằng chứng, viết báo cáo tuần 2]` | `[Giờ thật]` | `[Không]` | `reports/week2_report.md` | `[Không / Vấn đề gặp phải]` | 

## 8. Khai báo sử dụng AI (Phụ lục B)

* **Công cụ AI đã sử dụng:** `[Điền tên công cụ, VD: Claude (Anthropic), Gemini (Google)]`

* **Phần có AI hỗ trợ:** `[Điền cụ thể, VD: Hỗ trợ sinh mã nguồn Lambda, template CloudFormation/SAM, script kiểm thử demo, hướng dẫn thao tác và rà soát/định dạng báo cáo Markdown]`

* **Phần nhóm tự thực hiện:** `[Điền cụ thể, VD: Triển khai thực tế trên AWS Learner Lab, chạy kiểm thử và gỡ lỗi các sự cố phát sinh, chụp ảnh bằng chứng, kiểm tra đối chiếu số liệu]`

* **Cam kết:** Cả hai thành viên đã đọc hiểu toàn bộ mã nguồn, cấu hình và có thể giải thích chi tiết trong buổi vấn đáp.

## 9. Kế hoạch tuần 3

* Thiết lập hệ thống giám sát và cảnh báo tự động bằng **CloudWatch Alarms** (`DLQ > 0`, `ApproximateAgeOfOldestMessage`, `Lambda Errors`) kết nối với **SNS** kèm giải thích cơ sở chọn ngưỡng.

* Hoàn thiện bảo mật và gộp toàn bộ hạ tầng thành một template **CloudFormation/SAM** có tham số hóa.

* Thiết lập pipeline **CI/CD (CodePipeline / CodeBuild)** trong phạm vi quyền `LabRole` để tự động triển khai và chạy kiểm thử produce/consume.