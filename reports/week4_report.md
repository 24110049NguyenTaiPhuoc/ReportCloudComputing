<div align="center">

**TRƯỜNG ĐH CÔNG NGHỆ KỸ THUẬT TP. HỒ CHÍ MINH**  
**KHOA CÔNG NGHỆ THÔNG TIN**

# BÁO CÁO TUẦN 4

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

* **Repo GitHub:** https://github.com/24110049NguyenTaiPhuoc/ReportCloudComputing (nhánh `Week-4`)
* **Commit tuần 4:**
  * [`1503f9d`](https://github.com/24110049NguyenTaiPhuoc/ReportCloudComputing/commit/1503f9d): Add files via upload, 24 ảnh bằng chứng trong `Evidence/` (30/12/2026, Phước)
  * [`1476cb8`](https://github.com/24110049NguyenTaiPhuoc/ReportCloudComputing/commit/1476cb8): Add Week 4 report and architecture diagram (30/12/2026, Phúc)
* **Bằng chứng tuần 4 (24 ảnh ngày 30/12/2026):** [`Evidence/`](https://github.com/24110049NguyenTaiPhuoc/ReportCloudComputing/tree/Week-4/Evidence)
* **Cập nhật theo góp ý tuần 3:**
  * **File `.pyc` trên nhánh `Week-2`:** File `conftest.cpython-313-pytest-9.1.1.pyc` — [đã xóa / đã ghi chú], commit [hash commit].
  * **Cây mã nguồn tự chứa:** Tuần 4 đã gộp đầy đủ thư mục `src/` (từ gói `week4_full_tree.zip`) để có thể triển khai độc lập, commit [hash commit].
  * **Đối soát worklog ngày 25/12:** Ở báo cáo tuần 3, dòng worklog ngày 25/12 ghi kèm commit `edba817`.

---

## 1. Mục tiêu tuần 4

Giữ nguyên tính năng của stack `orders-app` từ tuần 3 và tập trung đo đạc hiệu năng, đánh giá chi phí, tinh chỉnh thông số Lambda và hoàn thiện sản phẩm cuối kỳ:

* Thực hiện **load test chính** với tải **500 đơn hàng trong 10 phút** cho cả **SQS Standard** và **SQS FIFO**, chèn thêm **14 đơn sai định dạng** vào mỗi hàng đợi để kiểm chứng DLQ và cảnh báo CloudWatch/SNS.
* Thu thập và so sánh các chỉ số **throughput**, độ trễ xử lý (**p50 / p95 / p99**), độ trễ API, số tin nhắn DLQ, lỗi/throttle, mức độ đồng thời tối đa, kích thước batch trung bình và **chi phí ước tính**.
* Chạy thí nghiệm bổ sung về **cửa sổ gom** và thí nghiệm **tải dồn dập (burst 300 đơn / 30 giây)** với hai cấu hình batch/concurrency khác nhau để đề xuất thông số phù hợp trong giới hạn 10 Lambda của Learner Lab.
* Thực hiện dọn dẹp tài nguyên, quay video demo, vẽ sơ đồ kiến trúc và hoàn thiện báo cáo tuần 4 cùng báo cáo cuối kỳ.

---

## 2. Phân công

| Thành viên | Vai trò | Công việc chính trong Tuần 4 |
| :--- | :--- | :--- |
| **24110049** – Nguyễn Tài Phước | Trưởng nhóm | Triển khai/cập nhật stack `orders-app`, chạy load test chính (`std-main`, `fifo-main`) và các thí nghiệm thông số (`std-w0`, `burstA`, `burstB`, `burstB2`), chụp 24 ảnh bằng chứng và chạy dọn dẹp tài nguyên |
| **24110304** – Đặng Nhật Phúc | Thành viên | Vẽ sơ đồ kiến trúc hệ thống, đối chiếu toàn bộ số liệu trên 24 ảnh bằng chứng, phân tích kết quả đo và hoàn thiện báo cáo tuần 4. |

---

## 3. Kiến trúc hệ thống

![Sơ đồ kiến trúc hệ thống xử lý đơn hàng](../docs/architecture.png)

Toàn bộ hạ tầng được định nghĩa trong một template SAM tham số hóa (`template.yaml`), triển khai thành stack `orders-app` trên AWS Learner Lab (`us-east-1`), chỉ sử dụng vai trò `LabRole` (không tạo tài nguyên IAM).

* **Luồng xử lý chính:** `Client / loadtest.py` gửi yêu cầu `POST /orders?queue=standard|fifo` tới **API Gateway (HTTP API)** → **Producer Lambda (`orders-app-producer`)** đẩy đơn hàng vào một trong hai nhánh:
  * **Nhánh Standard:** **SQS Standard (`orders-app-standard`)** kích hoạt **Processor Lambda** qua *event source mapping* (`BatchSize = 10`, `MaximumConcurrency = 4`, cửa sổ gom `0–1 s`).
  * **Nhánh FIFO:** **SQS FIFO** kích hoạt **Processor Lambda (`orders-app-processor-fifo`)** qua *event source mapping* (`BatchSize = 10`, `MaximumConcurrency = 4`, không có cửa sổ gom).
  * Cả hai Processor Lambda ghi đơn hàng vào **DynamoDB** (khóa chính `orderId`, chế độ *on-demand*) bằng thao tác `put_item` kèm `ConditionExpression: attribute_not_exists(orderId)` để đảm bảo tính lũy đẳng.
* **Nhánh lỗi:** Cả hai hàng đợi chính đặt `VisibilityTimeout = 60 s` và chuyển tin nhắn sang DLQ tương ứng (`orders-app-standard-dlq`, `orders-app-fifo-dlq.fifo`) sau 3 lần nhận thất bại (`maxReceiveCount = 3`).
* **Lớp giám sát:** **CloudWatch** gồm **7 Alarms** (`DLQ > 0`, tuổi tin nhắn cũ nhất `> 300 s`, `Lambda Errors > 0`) và **Dashboard `orders-app-overview`**; khi có cảnh báo sẽ gửi qua **SNS** tới email `24110049@student.hcmute.edu.vn`.
* **Ngân sách đồng thời (giới hạn 10 Lambda của Learner Lab):** `Standard (4) + FIFO (4) + Producer (~2) = 10 Lambda`.
* **Hiện trạng CI/CD:** Cấu hình CodePipeline/CodeBuild đã được viết trong repo nhưng chưa triển khai được trên Learner Lab do chính sách `Pvoclabs2` chặn `codebuild:CreateProject` (như đã báo cáo ở Tuần 3).

---

## 4. Phương pháp đo

* **Công cụ phát tải:** Gửi đơn hàng tới API Gateway theo lưu lượng cấu hình và ghi nhận **độ trễ API** (thời gian từ khi gửi request tới khi API Gateway trả về phản hồi).
* **Công cụ phân tích:** Đọc dữ liệu từ bảng DynamoDB `orders-app-orders` và chỉ số CloudWatch để tổng hợp:
  * **Độ trễ xử lý:** thời điểm Processor Lambda ghi vào DynamoDB trừ đi thời điểm gửi đơn.
  * **Số đơn xử lý:** lấy theo từng `run-id` từ `analyze.py`, **không** dùng tổng số dòng toàn bảng DynamoDB (vì bảng còn lưu đơn từ các lần chạy thử trước đó: 560 dòng sau `std-main`, 1060 dòng sau `fifo-main`).
  * **Throughput, DLQ, Errors/Throttles, Đồng thời tối đa, Batch trung bình:** lấy từ log và chỉ số SQS/Lambda trên CloudWatch.
  * **Chi phí ước tính:** tính theo đơn giá niêm yết của AWS.
* **Quy ước thời gian:** Giờ trình bày trong bảng là **giờ Việt Nam (UTC+7)**; mốc giờ UTC trên ảnh chụp chênh 7 giờ.

---

## 5. Kết quả load test chính (500 đơn / 10 phút)

Hai run chính gửi 500 đơn trong 600 giây (tốc độ gửi **0,835 đơn/giây**) và chèn thêm **14 đơn sai định dạng** thẳng vào hàng đợi.

| Run | Cấu hình | Điều kiện | Đơn xử lý | Throughput (đơn/giây) | Độ trễ xử lý p50 / p95 / p99 (ms) | Độ trễ API p50 / p95 (ms) | DLQ | Errors / Throttles | Đồng thời tối đa | Batch TB | Chi phí ước tính (USD) |
| :--- | :--- | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `std-main` | Standard, batch 10, conc. 4, cửa sổ gom 1 s | 500 đơn / 600 s + 14 đơn lỗi (08:53–09:03) | 500 | 0,828 | 2450 / 7369 / 10584 | 38,9 / 78,3 | 14 | 0 / 0 | 2,0 | 1,06 | 0,001576 |
| `fifo-main` | FIFO, batch 10, conc. 4, không có cửa sổ gom | 500 đơn / 600 s + 14 đơn lỗi (09:22–09:32) | 500 | 0,836 | 21 / 35 / 46 | 43,3 / 59,5 | 14 | 0 / 0 | 4,0 | 1,06 | 0,001563 |

* **Kiểm chứng DLQ và cảnh báo:** Trong `std-main`, 14 đơn lỗi đi vào `orders-app-standard-dlq` (Hình 3); alarm `orders-app-dlq-standard-not-empty` chuyển `ALARM` (Hình 5) với datapoint `14,0 > 0` lúc 01:56 UTC và gửi email SNS lúc 01:58:51 UTC (08:58 giờ VN, Hình 6). Dashboard 1h ghi nhận DLQ Standard lên 14 rồi về 0 sau khi nhóm xóa DLQ (Hình 7). Trong `fifo-main`, 14 đơn lỗi cũng đi đủ vào `orders-app-fifo-dlq.fifo` (Hình 9).
* **Bằng chứng liên quan:** Hình 1–11 (Mục 13).

---

## 6. Giải thích kết quả và thí nghiệm cửa sổ gom (`std-w0`)

* **Độ tin cậy và khả năng đáp ứng:** Cả hai run chính đều xử lý đủ **500/500 đơn**, chuyển đúng **14/14 đơn lỗi** vào DLQ, không phát sinh lỗi Lambda hay throttle (`0 / 0`). Mức đồng thời tối đa đạt **2,0** (Standard) và **4,0** (FIFO), nằm xa giới hạn 10 của Learner Lab.
* **Không tồn đọng hàng đợi:** Throughput (`0,828` và `0,836` đơn/giây) gần bằng tốc độ gửi (`0,835` đơn/giây), cho thấy hệ thống xử lý kịp thời, không tích tụ hàng tồn.
* **Nguyên nhân chênh lệch độ trễ giữa `std-main` và `fifo-main`:** Ở run chính, độ trễ xử lý p50 của Standard (`2450 ms`) cao hơn rất nhiều so với FIFO (`21 ms`). Nguyên nhân là hai run **không cùng cấu hình**: Standard đang bật cửa sổ gom (`MaximumBatchingWindowInSeconds = 1`), còn FIFO không có cửa sổ gom (SQS FIFO không hỗ trợ cửa sổ gom ở chế độ on-demand). Nhóm triển khai lại Standard với **cửa sổ gom bằng 0** (xác nhận `Enabled 10 0`, Hình 12) và chạy bổ sung `std-w0` (300 đơn / 300 giây, tốc độ gửi `1,003` đơn/giây, không đơn lỗi):

| Run | Cấu hình | Điều kiện | Đơn xử lý | Throughput (đơn/giây) | Độ trễ xử lý p50 / p95 / p99 (ms) | Độ trễ API p50 / p95 (ms) | DLQ | Errors / Throttles | Đồng thời tối đa | Batch TB | Chi phí ước tính (USD) |
| :--- | :--- | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `std-w0` | Standard, batch 10, conc. 4, **cửa sổ gom 0** | 300 đơn / 300 s, không đơn lỗi (~09:46–09:51) | 300 | 1,006 | 43 / 63 / 111 | 43,5 / 61,7 | 0 | 0 / 0 | 3,0 | 1,0 | 0,000883 |

* Khi tắt cửa sổ gom, độ trễ p50 của Standard giảm từ **2450 ms xuống 43 ms** (p95 giảm từ 7369 ms xuống 63 ms), cùng bậc độ lớn với FIFO (Hình 12–14). Điều này chứng minh chênh lệch ở run chính chủ yếu do **cửa sổ gom**, không phải do bản chất SQS Standard chậm hơn FIFO.
* Ở tải thấp `0,83–1,0` đơn/giây, kích thước batch trung bình chỉ đạt `1,0–1,06` dù `BatchSize = 10`: cửa sổ gom không gom thêm được tin nhắn mà chỉ làm đơn chờ lâu hơn; cửa sổ gom chỉ có lợi ở tải cao.

---

## 7. Thí nghiệm batch và concurrency

Nhóm gửi dồn **300 đơn trong 30 giây** (tốc độ gửi khoảng **10,02 đơn/giây**) vào SQS Standard với cửa sổ gom bằng 0 để so sánh hai cấu hình:

* **Cấu hình A (`burstA`):** `BatchSize = 1`, `MaximumConcurrency = 2` (xác nhận `Enabled 1 0 2`, Hình 15).
* **Cấu hình B (`burstB`, `burstB2`):** `BatchSize = 10`, `MaximumConcurrency = 4` (xác nhận `Enabled 10 0 4`, Hình 18).

| Run | Cấu hình | Thời gian chạy & khoảng nghỉ trước đó | Đơn xử lý | Throughput (đơn/giây) | Độ trễ xử lý p50 / p95 / p99 (ms) | Độ trễ API p50 / p95 (ms) | Errors / Throttles | Đồng thời tối đa | Batch TB | Chi phí ước tính (USD) |
| :--- | :--- | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `burstA` | Standard, **batch 1, conc. 2**, cửa sổ 0 | 10:01:15–10:01:45 (nghỉ ~9,7 phút sau `std-w0`) | 300 | 10,342 | 13 / 83 / 353 | 45,7 / 65,0 | 0 / 0 | 2,0 | 1,0 | 0,000837\* |
| `burstB` | Standard, **batch 10, conc. 4**, cửa sổ 0 | 10:18:47–10:19:17 (nghỉ ~17 phút sau `burstA`) | 300 | 10,337 | 39 / 2367 / 3514 | 41,3 / 61,5 | 0 / 0 | 4,0 | 1,15 | 0,000755 |
| `burstB2` | Standard, **batch 10, conc. 4**, cửa sổ 0 | 10:28:09–10:28:39 (nghỉ ~8,9 phút sau `burstB`) | 300 | 10,139 | 37 / 53 / 96 | 33,1 / 70,9 | 0 / 0 | 2,0 | 1,01 | 0,000741 |

*\*Lưu ý: Chi phí của `burstA` được tính với `--batch-size 1`, các run khác dùng mặc định `10`, nên không so sánh trực tiếp giá trị tuyệt đối.*

**Nhận xét (Hình 15–22):**

* Ở tải dồn dập ~10 đơn/giây, cả hai cấu hình A và B đều xử lý đủ **300/300 đơn**, không lỗi, không throttle, p50 dưới **40 ms**. Khi Lambda chạy liên tục, p95 của cả hai đều dưới **100 ms** (`burstA`: 83 ms; `burstB2`: 53 ms).
* Đuôi chậm bất thường ở `burstB` (p95 `2367 ms`, p99 `3514 ms`) **nhiều khả năng do khởi động lạnh (cold start)**: `burstB` có khoảng nghỉ trước đó dài nhất (~17 phút, so với ~8,9–9,7 phút ở các run khác), và khi chạy lại cùng cấu hình (`burstB2`) thì p95 giảm còn `53 ms`. Tuy nhiên, đây là suy luận vì nhóm chưa kiểm chứng trực tiếp bằng chỉ số `Init Duration` trong CloudWatch Logs.
* Ở mức tải này, hai cấu hình A và B cho hiệu năng ngang nhau.

---

## 8. Khuyến nghị cấu hình

* **`BatchSize = 10`, `MaximumConcurrency = 4`** cho mỗi hàng đợi (Standard và FIFO), giữ đúng ngân sách đồng thời `4 + 4 + ~2 = 10 Lambda`. Dù ở tải 10 đơn/giây hai cấu hình A và B ngang nhau, nhóm chọn cấu hình B theo thiết kế để có dư địa khi lưu lượng tăng và tận dụng gom batch khi có burst.
* **`MaximumBatchingWindowInSeconds = 0`** cho SQS Standard khi tải thấp (dưới khoảng 1–2 đơn/giây) để tránh độ trễ chờ; chỉ đặt lại `1 s` khi lưu lượng thực tế cao hơn nhiều.

---

## 9. Chi phí

* **Chi phí ước tính theo đơn giá niêm yết:** `std-main` ($0,001576) và `fifo-main` ($0,001563) chỉ chênh nhau **$0,000013** — nằm trong sai số của bộ ước tính nên không kết luận hàng đợi nào rẻ hơn. Các run còn lại: `std-w0` ($0,000883), `burstA` ($0,000837, tính với `--batch-size 1`), `burstB` ($0,000755), `burstB2` ($0,000741).
* **Ngân sách AWS Learner Lab:** Ảnh chụp lúc **10:43** ngày 30/12/2026 (Hình 24) hiển thị **Used $0.2 of $50**. Số liệu ngân sách Learner Lab cập nhật chậm nên có thể chưa phản ánh đầy đủ toàn bộ các run thực hiện trong ngày.

---

## 10. Dọn dẹp và demo

* **Dọn dẹp tài nguyên (`scripts/cleanup.py`):**
  * Chạy khô (dry-run): `[bổ sung sau khi chạy cleanup.py]`
  * Chạy xóa (`--yes`): `[bổ sung sau khi chạy cleanup.py]`
  * Số tài nguyên còn lại sau dọn dẹp: `[0 — bổ sung ảnh xác nhận]`
* **Video demo (≤ 10 phút):** `[điền tên file / đường dẫn video sau khi quay xong]`

---

## 11. Khó khăn và cách giải quyết

1. **Cả hai trigger Lambda bị `Disabled` sau khi lab khởi động lại:** Lệnh `age-resume` chỉ bật lại trigger Standard, khiến trigger FIFO vẫn tắt.
   * *Cách giải quyết:* Bật thủ công trigger FIFO bằng `aws lambda update-event-source-mapping --uuid <UUID> --enabled` và luôn kiểm tra `list-event-source-mappings` trước khi chạy tải.
2. **Phiên CloudShell mới làm mất biến `ARTIFACT_BUCKET`:** Khiến `deploy.sh` báo không tìm thấy stack `orders-foundation`.
   * *Cách giải quyết:* Thiết lập lại biến môi trường `ARTIFACT_BUCKET` trước khi deploy.
3. **Gõ nhầm `StdMaxConcurrency=22` khi deploy:** Template SAM từ chối giá trị lớn hơn 8 và không thay đổi stack — xác nhận ràng buộc trong template hoạt động đúng để bảo vệ trần 10 Lambda.
4. **Dán hai lệnh liền nhau trên một dòng:** CloudShell báo lỗi tham số, không ảnh hưởng stack; chạy tách từng lệnh thì bình thường.
5. **File log rỗng khi load test đang chạy:** Chỉ hiển thị `nohup: ignoring input` do Python đệm đầu ra khi ghi vào file; log chỉ xuất hiện đầy đủ sau khi tiến trình kết thúc.
6. **Chênh lệch độ trễ bất thường ở run chính (Standard chậm hơn FIFO ~100 lần):** Nhóm giữ nguyên số đo và chạy bổ sung `std-w0` để xác định nguyên nhân là cửa sổ gom 1 giây.
7. **Đuôi chậm bất thường ở `burstB` (p95 2367 ms):** Nhóm chạy lặp lại (`burstB2`, p95 53 ms) và ghi nhận đầy đủ cả ba run kèm khoảng nghỉ để phân tích khách quan.

---

## 12. Hạn chế

* Mỗi cấu hình chỉ chạy một lần (riêng cấu hình B chạy hai lần để đối chứng), chưa đủ mẫu để thống kê phân phối sai số.
* Mức tải thử nghiệm tối đa chỉ đạt ~10 đơn/giây.
* Chi phí từng run là ước tính theo đơn giá niêm yết (chưa trừ Free Tier và chưa đối chiếu hóa đơn).
* Giải thích khởi động lạnh ở `burstB` chưa được kiểm chứng trực tiếp qua `Init Duration` trong CloudWatch Logs.
* Hai run chính có khác biệt về cấu hình cửa sổ gom ban đầu (đã làm rõ bằng `std-w0`).
* Pipeline CI/CD không triển khai được trên Learner Lab do giới hạn quyền `Pvoclabs2`.

---

## 13. Danh mục hình minh họa

| Hình | Nội dung | File ảnh |
| :---: | :--- | :--- |
| 1 | Log load test `std-main` | [Screenshot 2026-12-30 091241.png](https://github.com/24110049NguyenTaiPhuoc/ReportCloudComputing/blob/Week-4/Evidence/Screenshot%202026-12-30%20091241.png) |
| 2 | Bảng phân tích `std-main` | [Screenshot 2026-12-30 091037.png](https://github.com/24110049NguyenTaiPhuoc/ReportCloudComputing/blob/Week-4/Evidence/Screenshot%202026-12-30%20091037.png) |
| 3 | DLQ Standard = 14 | [Screenshot 2026-12-30 091414.png](https://github.com/24110049NguyenTaiPhuoc/ReportCloudComputing/blob/Week-4/Evidence/Screenshot%202026-12-30%20091414.png) |
| 4 | Số đơn trong DynamoDB: 560 | [Screenshot 2026-12-30 091437.png](https://github.com/24110049NguyenTaiPhuoc/ReportCloudComputing/blob/Week-4/Evidence/Screenshot%202026-12-30%20091437.png) |
| 5 | Trạng thái alarm sau `std-main` (DLQ Standard `ALARM`) | [Screenshot 2026-12-30 091516.png](https://github.com/24110049NguyenTaiPhuoc/ReportCloudComputing/blob/Week-4/Evidence/Screenshot%202026-12-30%20091516.png) |
| 6 | Email SNS `ALARM: orders-app-dlq-standard-not-empty` | [Screenshot 2026-12-30 091556.png](https://github.com/24110049NguyenTaiPhuoc/ReportCloudComputing/blob/Week-4/Evidence/Screenshot%202026-12-30%20091556.png) |
| 7 | Dashboard 1h (DLQ lên 14, tuổi tin nhắn, concurrent) | [Screenshot 2026-12-30 092630.png](https://github.com/24110049NguyenTaiPhuoc/ReportCloudComputing/blob/Week-4/Evidence/Screenshot%202026-12-30%20092630.png) |
| 8 | Log load test `fifo-main` | [Screenshot 2026-12-30 093749.png](https://github.com/24110049NguyenTaiPhuoc/ReportCloudComputing/blob/Week-4/Evidence/Screenshot%202026-12-30%20093749.png) |
| 9 | DLQ FIFO = 14 | [Screenshot 2026-12-30 093811.png](https://github.com/24110049NguyenTaiPhuoc/ReportCloudComputing/blob/Week-4/Evidence/Screenshot%202026-12-30%20093811.png) |
| 10 | Số đơn trong DynamoDB: 1060 | [Screenshot 2026-12-30 093831.png](https://github.com/24110049NguyenTaiPhuoc/ReportCloudComputing/blob/Week-4/Evidence/Screenshot%202026-12-30%20093831.png) |
| 11 | Bảng phân tích `fifo-main` | [Screenshot 2026-12-30 094117.png](https://github.com/24110049NguyenTaiPhuoc/ReportCloudComputing/blob/Week-4/Evidence/Screenshot%202026-12-30%20094117.png) |
| 12 | Deploy cửa sổ gom 0 và xác nhận cấu hình | [Screenshot 2026-12-30 094615.png](https://github.com/24110049NguyenTaiPhuoc/ReportCloudComputing/blob/Week-4/Evidence/Screenshot%202026-12-30%20094615.png) |
| 13 | Bảng phân tích `std-w0` | [Screenshot 2026-12-30 095601.png](https://github.com/24110049NguyenTaiPhuoc/ReportCloudComputing/blob/Week-4/Evidence/Screenshot%202026-12-30%20095601.png) |
| 14 | Log `std-w0` | [Screenshot 2026-12-30 095634.png](https://github.com/24110049NguyenTaiPhuoc/ReportCloudComputing/blob/Week-4/Evidence/Screenshot%202026-12-30%20095634.png) |
| 15 | Deploy cấu hình A (batch 1, conc. 2) | [Screenshot 2026-12-30 100039.png](https://github.com/24110049NguyenTaiPhuoc/ReportCloudComputing/blob/Week-4/Evidence/Screenshot%202026-12-30%20100039.png) |
| 16 | Bảng phân tích `burstA` | [Screenshot 2026-12-30 101256.png](https://github.com/24110049NguyenTaiPhuoc/ReportCloudComputing/blob/Week-4/Evidence/Screenshot%202026-12-30%20101256.png) |
| 17 | Log `burstA` | [Screenshot 2026-12-30 101320.png](https://github.com/24110049NguyenTaiPhuoc/ReportCloudComputing/blob/Week-4/Evidence/Screenshot%202026-12-30%20101320.png) |
| 18 | Deploy cấu hình B (batch 10, conc. 4) | [Screenshot 2026-12-30 101825.png](https://github.com/24110049NguyenTaiPhuoc/ReportCloudComputing/blob/Week-4/Evidence/Screenshot%202026-12-30%20101825.png) |
| 19 | Bảng phân tích `burstB` | [Screenshot 2026-12-30 102541.png](https://github.com/24110049NguyenTaiPhuoc/ReportCloudComputing/blob/Week-4/Evidence/Screenshot%202026-12-30%20102541.png) |
| 20 | Log `burstB` | [Screenshot 2026-12-30 104111.png](https://github.com/24110049NguyenTaiPhuoc/ReportCloudComputing/blob/Week-4/Evidence/Screenshot%202026-12-30%20104111.png) |
| 21 | Bảng phân tích `burstB2` | [Screenshot 2026-12-30 103416.png](https://github.com/24110049NguyenTaiPhuoc/ReportCloudComputing/blob/Week-4/Evidence/Screenshot%202026-12-30%20103416.png) |
| 22 | Log `burstB2` | [Screenshot 2026-12-30 104135.png](https://github.com/24110049NguyenTaiPhuoc/ReportCloudComputing/blob/Week-4/Evidence/Screenshot%202026-12-30%20104135.png) |
| 23 | Dashboard 3h (tất cả các run) | [Screenshot 2026-12-30 104217.png](https://github.com/24110049NguyenTaiPhuoc/ReportCloudComputing/blob/Week-4/Evidence/Screenshot%202026-12-30%20104217.png) |
| 24 | Ngân sách Learner Lab ($0.2 / $50) | [Screenshot 2026-12-30 104302.png](https://github.com/24110049NguyenTaiPhuoc/ReportCloudComputing/blob/Week-4/Evidence/Screenshot%202026-12-30%20104302.png) |

---

## Phụ lục A. Nhật ký công việc

### 24110049 – Nguyễn Tài Phước

| Ngày | Công việc thực hiện | Số giờ | Dịch vụ AWS | Bằng chứng | Vấn đề và cách giải quyết |
| :---: | :--- | :---: | :--- | :--- | :--- |
| 30/12 | Chạy load test chính (`std-main`, `fifo-main`), thí nghiệm cửa sổ gom (`std-w0`) và tải dồn dập (`burstA`, `burstB`, `burstB2`), chụp 24 ảnh bằng chứng và push lên nhánh `Week-4` | 5 | CloudFormation, API Gateway, Lambda, SQS, DynamoDB, CloudWatch, SNS | `Evidence/` (24 ảnh), commit `1503f9d` | Trigger FIFO bị `Disabled` sau khi khởi động lại Lab (bật lại bằng CLI); mất biến `ARTIFACT_BUCKET` ở phiên CloudShell mới |
| 01/01 | [Bổ sung các ngày còn lại: push mã nguồn, dọn dẹp cleanup.py, quay video demo...] | 3 | CloudFormation, API Gateway, Lambda, SQS, DynamoDB, CloudWatch, SNS | [Google Drive](https://drive.google.com/file/d/1DZGRlu3Rpn3OSZxZ-aChrtEOr-zTZDpt/view?usp=sharing) | Không |

### 24110304 – Đặng Nhật Phúc

| Ngày | Công việc thực hiện | Số giờ | Dịch vụ AWS | Bằng chứng | Vấn đề và cách giải quyết |
| :---: | :--- | :---: | :--- | :--- | :--- |
| 30/12 | Vẽ sơ đồ kiến trúc (`docs/architecture.png`), đối chiếu toàn bộ số liệu 24 ảnh trong `Evidence/` và hoàn thiện báo cáo `reports/week4_report.md` | 2 | Không | Không | Không |
| 30/12 | Đối chiếu toàn bộ số liệu 24 ảnh trong `Evidence/` và hoàn thiện báo cáo `reports/week4_report.md` | 6 | Không | `docs/architecture.png`, `reports/week4_report.md` | Đối chiếu từng mốc giờ UTC/VN và các số đo `analyze.py` |