# Thông báo đăng ký môn học với RabbitMQ

Khi sinh viên đăng ký một môn, chương trình Đăng ký phát một thông báo để ba chương trình độc lập gửi email, tính học phí và cập nhật thời khóa biểu.

[Trả lời 5 câu hỏi](#kết-quả-thực-nghiệm) · [Chạy thử](#chạy-thử) · [Chạy từng chương trình](#chạy-từng-chương-trình)

## Cách hệ thống hoạt động

Mỗi thông báo gồm mã thông báo (`event_id`), mã sinh viên (`student_id`), mã môn (`course_id`) và số tín chỉ (`credits`). Chương trình Đăng ký gửi thông báo đến exchange `course.registered` kiểu `fanout`. RabbitMQ chuyển một bản sao đến mỗi hàng đợi đã liên kết với exchange.

| Chương trình | Hàng đợi | Kết quả khi SV01 đăng ký CSDL, 3 tín chỉ |
| --- | --- | --- |
| [Email](email_worker.py) | `course.email` | In xác nhận gửi email mô phỏng cho SV01 |
| [Học phí](tuition.py) | `course.tuition` | Tính 3 × 500.000 = 1.500.000 đồng |
| [Thời khóa biểu](timetable.py) | `course.timetable` | Thêm CSDL vào danh sách môn của SV01 |

Câu 2 thử cho cả ba chương trình đọc chung một hàng đợi. Câu 4 bổ sung chương trình [Thống kê](stats.py) để đếm sĩ số từng môn.

## Kết quả thực nghiệm

Mỗi câu gồm tình huống trong đề và một phép thử mở rộng với **100 đăng ký**. Các bảng và ảnh bên dưới cùng lấy từ một lần chạy `python demo.py --measure` với RabbitMQ 4.2.9, Python 3.12.4 và Pika 1.3.2.

Mỗi đăng ký có một `event_id` riêng. Chương trình đối chiếu từng mã gửi và nhận để phát hiện cả trường hợp thiếu một bản tin nhưng nhận trùng bản tin khác. **Lượt nhận** tính cả các bản sao, còn **số đăng ký** chỉ tính các mã khác nhau.

### Câu 1. Đăng ký một môn, cả ba chương trình có nhận được thông báo không?

**Có.** Khi SV01 đăng ký CSDL, cả ba chương trình in cùng một mã thông báo. Exchange `fanout` gửi một bản sao đến mỗi hàng đợi đã liên kết. Khi 100 sinh viên đăng ký CSDL, mỗi chương trình đều nhận đủ 100 mã.

| Chương trình | Số mã nhận được / số mã gửi | Tỷ lệ nhận |
| --- | ---: | ---: |
| Email | 100/100 | 100% |
| Học phí | 100/100 | 100% |
| Thời khóa biểu | 100/100 | 100% |

![Câu 1. Một đăng ký đến cả ba chương trình. Với 100 đăng ký, ba hàng đợi tạo ra 300 lượt nhận.](evidence/question-1.png)

### Câu 2. Điều gì xảy ra khi cả ba chương trình đọc chung một hàng đợi?

**Ba chương trình chia nhau xử lý các thông báo.** RabbitMQ giao mỗi bản tin cho một chương trình tại một thời điểm. Khi chương trình đó xác nhận thành công, RabbitMQ xóa bản tin khỏi hàng đợi. Với cùng quy mô 100 đăng ký, Học phí chỉ nhận 25 mã nên bỏ sót 75 đăng ký.

| Cấu hình | Email | Học phí | Thời khóa biểu | Tổng lượt nhận |
| --- | ---: | ---: | ---: | ---: |
| Ba hàng đợi riêng (câu 1) | 100 | 100 | 100 | **300** |
| Một hàng đợi chung | 49 | 25 | 26 | **100** |

Trong phép thử mở rộng, cả ba chương trình cùng hoạt động và không bị giới hạn số lượt nhận. Cả 100 mã đều xuất hiện đúng một lần trên toàn hệ thống. Cách phân chia 49/25/26 có thể thay đổi theo tốc độ xử lý của từng chương trình.

![Câu 2. Email nhận 49, Học phí nhận 25 và Thời khóa biểu nhận 26 thông báo từ hàng đợi chung.](evidence/question-2.png)

### Câu 3. Tắt Học phí, đăng ký 5 môn rồi bật lại thì có nhận đủ không?

**Có.** Hàng đợi của Học phí vẫn tồn tại khi chương trình dừng. Sau khi bật lại, Học phí xử lý đủ 5 môn, tổng cộng 13 tín chỉ. Nếu hàng đợi chưa được tạo và liên kết lúc gửi, cần chạy `init` rồi dùng `resend` để phát lại các bản tin đã lưu.

| Chỉ số | Theo đề bài | Thử mở rộng |
| --- | ---: | ---: |
| Số thông báo chờ khi Học phí tắt | 5 | 100 |
| Số mã nhận được sau khi bật lại | 5/5 | 100/100 |
| Số thông báo còn chờ | 0 | 0 |
| Tỷ lệ thất thoát | 0% | 0% |
| Tổng số tín chỉ | 13 | 300 |
| Tổng học phí | 6.500.000 đồng | 150.000.000 đồng |

Ở lần thử 100 môn, mỗi môn có 3 tín chỉ. Học phí mất **0,984 giây** từ lúc khởi chạy tiến trình đến khi xử lý xong và thoát. Thời gian này bao gồm cả khởi động Python, kết nối RabbitMQ và ghi SQLite. Phép thử chỉ dừng chương trình Học phí, còn RabbitMQ chạy liên tục.

![Câu 3. Học phí xử lý hết hai đợt tồn đọng gồm 5 và 100 thông báo.](evidence/question-3.png)

### Câu 4. Thêm chương trình Thống kê sĩ số có cần sửa chương trình Đăng ký không?

**Không cần.** Thống kê tự tạo hàng đợi và liên kết với exchange hiện có. Hàng đợi mới nhận các thông báo phát từ thời điểm liên kết. Trong lần thử đầu, mã băm SHA-256 của `register.py` giống nhau trước và sau khi thêm Thống kê.

| Lần thử | Số sinh viên khác nhau đăng ký CSDL | Sĩ số ghi nhận | Chênh lệch |
| --- | ---: | ---: | ---: |
| Ban đầu | 2 | 2 | 0 |
| Mở rộng | 100 | 100 | 0 |

Chương trình kiểm tra sĩ số sau từng lượt đăng ký. Cả 100 lần cập nhật đều khớp với số sinh viên đã đăng ký đến thời điểm đó.

![Câu 4. Mã băm của chương trình Đăng ký và kết quả đếm sĩ số CSDL ở hai lần thử.](evidence/question-4.png)

### Câu 5. Gửi cùng một thông báo hai lần có làm học phí bị cộng hai lần không?

**Học phí chỉ tính một lần cho mỗi mã.** Lệnh `resend` giữ nguyên `event_id`. Học phí dùng mã này làm khóa chính trong SQLite nên lần nhận trùng không tạo thêm bản ghi. Khi gửi cùng một đăng ký hai lần và khởi động lại Học phí giữa hai lượt, tổng tiền vẫn là 1.500.000 đồng.

Ở phép thử mở rộng, một sinh viên đăng ký 100 môn, mỗi môn 3 tín chỉ. Mỗi mã được gửi **3 lần, gồm 1 lần đầu và 2 lần gửi lại**. Học phí nhận đủ 300 lượt và bỏ qua 200 lượt trùng.

| Cách tính | Số lượt tính phí | Tổng học phí | Số tiền tính thừa |
| --- | ---: | ---: | ---: |
| Cộng tiền cho mọi lượt nhận (tính đối chiếu) | 300 | 450.000.000 đồng | 300.000.000 đồng |
| Chỉ tính một lần cho mỗi mã (kết quả thực tế) | 100 | 150.000.000 đồng | **0 đồng** |

Mức 450.000.000 đồng được tính từ 300 lượt nhận trong cùng lần chạy. Tổng đúng là 100 môn × 3 tín chỉ × 500.000 đồng = **150.000.000 đồng**.

![Câu 5. Hai lượt gửi cùng mã chỉ tạo một khoản phí. Khi tăng lên 300 lượt nhận, Học phí bỏ qua 200 bản trùng.](evidence/question-5.png)

## Chạy thử

Cần Python 3.10 trở lên và Docker Compose. Mở PowerShell tại thư mục gốc của repo rồi chạy các lệnh sau.

```powershell
docker compose up -d --wait
python -m venv .venv
$python = '.\.venv\Scripts\python.exe'
& $python -m pip install -r requirements.txt
& $python demo.py --measure
```

[Demo](demo.py) chạy từng chương trình trong một tiến trình riêng và in `PASS` khi các kiểm tra của từng câu đều đạt. Mỗi kịch bản dùng hàng đợi và dữ liệu SQLite tạm riêng. Để chạy riêng một câu, truyền số từ 1 đến 5, ví dụ `& $python demo.py 3 --measure`. Bỏ `--measure` để chỉ chạy các tình huống gốc. Khi đo theo lô, demo dùng chung hàm gửi của `register.py` và một kết nối cho cả lô. Các mã thông báo, thời gian chạy và tỷ lệ phân chia ở câu 2 có thể khác giữa các lần chạy.

## Chạy từng chương trình

**1. Tạo hàng đợi.** Trong cửa sổ PowerShell vừa dùng để cài đặt, chạy lệnh sau trước khi đăng ký môn đầu tiên.

```powershell
& $python register.py init
```

**2. Khởi động các chương trình nhận thông báo.** Mở ba cửa sổ PowerShell tại thư mục gốc, mỗi cửa sổ chạy một lệnh.

```powershell
& .\.venv\Scripts\python.exe email_worker.py
& .\.venv\Scripts\python.exe tuition.py
& .\.venv\Scripts\python.exe timetable.py
```

Để thử câu 4, mở thêm một cửa sổ và chạy `& .\.venv\Scripts\python.exe stats.py` trước khi gửi thông báo.

**3. Đăng ký và gửi lại.** Quay về cửa sổ đầu tiên, chạy lệnh `add`. Thay `<EVENT_ID>` bằng mã vừa in ra trước khi chạy `resend`.

```powershell
& $python register.py add SV01 CSDL 3
& $python register.py resend '<EVENT_ID>'
```

Để thử câu 2, thêm `--shared` sau tên mỗi tệp Python ở cả ba bước, bắt đầu bằng `& $python register.py --shared init`.

**4. Dừng chương trình.** Nhấn Ctrl+C trong từng cửa sổ nhận thông báo. Chạy `docker compose down` để dừng RabbitMQ và giữ lại dữ liệu trong volume.

<details>
<summary>Cấu hình kết nối và cách lưu thông báo</summary>

- RabbitMQ mặc định lắng nghe tại `127.0.0.1:5672`. Để đổi cổng, đặt `$env:COURSE_AMQP_PORT = '5673'` trong từng cửa sổ trước khi chạy Docker Compose và các chương trình Python. Có thể đặt `COURSE_AMQP_URL` để kết nối đến máy chủ khác.
- [Đăng ký](register.py) lưu thông báo vào SQLite trong `.state/` trước khi gửi và chờ RabbitMQ xác nhận. Nếu gửi thất bại, có thể dùng `resend` với mã đã lưu.
- [Mã dùng chung](common.py) khai báo hàng đợi bền vững (`durable`). Đăng ký gửi bản tin ở chế độ lưu bền vững (`persistent`) để bản tin có thể tồn tại qua lần khởi động lại RabbitMQ.
- Học phí, Thời khóa biểu và Thống kê chỉ gửi xác nhận thủ công (`ACK`) sau khi ghi dữ liệu thành công. Nếu kết nối bị ngắt trước khi xác nhận, RabbitMQ có thể giao lại bản tin.

</details>

## Tài liệu tham khảo

[Phát thông báo đến nhiều hàng đợi](https://www.rabbitmq.com/tutorials/tutorial-three-python) · [Nhiều chương trình đọc chung hàng đợi](https://www.rabbitmq.com/tutorials/tutorial-two-python) · [Xác nhận gửi và nhận](https://www.rabbitmq.com/docs/confirms)
