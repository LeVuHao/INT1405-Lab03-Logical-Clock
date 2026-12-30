# Logical Clock Simulator (Lamport Clock & Vector Clock)

## (A) Thông tin Trường, Môn học & Sinh viên

| Thông tin | Chi tiết |
| :--- | :--- |
| **Trường / Khoa** | Khoa Công nghệ Thông tin 2 — Học viện Công nghệ Bưu chính Viễn thông - Phân viện Thành phố Hồ Chí Minh |
| **Môn học phần** | `INT1405` — Các Hệ thống Phân tán (Distributed Systems) |
| **Nhóm bài tập** | Nhóm 1 — Bài điểm danh (Attendance Labs) |
| **Chương / Bài giảng** | Lecture 03 — Time and Synchronization (Slides 51–54) |
| **Sinh viên thực hiện** | **Lê Vũ Hảo** |
| **Mã sinh viên** | `N23DCCN154` |
| **Email trường** | `n23dccn154@student.ptithcm.edu.vn` |
| **Giảng viên hướng dẫn** | TS. Lê Hà Thanh (`lehathanh@ptithcm.edu.vn`) |

---

## (B) Mô tả bài tập, Hướng dẫn cài đặt & Minh chứng thực thi

### 1. Mô tả bài tập theo yêu cầu môn học
Mô phỏng đồng hồ logic trên 3 tiến trình đồng thời (`P0`, `P1`, `P2`) giao tiếp bất đồng bộ thông qua hàng đợi truyền thông điệp an toàn luồng (*No Shared Memory*):
- Cập nhật đồng hồ vô hướng **Lamport** (`max(L_j, t) + 1`) cho sự kiện nội bộ, gửi và nhận.
- Cập nhật đồng hồ **Vector** kích thước 3 (hợp nhất cực đại từng thành phần trước khi tăng chỉ số riêng).
- Phát hiện tự động các cặp sự kiện đồng thời / xung đột (`||`) và ghi log chi tiết.

**Tiêu chí đánh giá (Rubric):**
- Lamport Clock Update Mechanics (25%)
- Vector Clock Merge Logic (35%)
- Concurrency Conflict Detection (20%)
- Code Quality & Logging Transparency (20%)

### 2. Cấu trúc thư mục dự án
- `logical_clock_simulator.py`: Mô phỏng 3 thread `P0, P1, P2` giao tiếp qua `queue.Queue`.
- `LogicalClockSimulator.java`: Phiên bản Java dùng `LinkedBlockingQueue`.
- `scenarios.py`, `run_lab.py`, `test_lab.py`: Bộ 5 kịch bản kiểm thử tự động (`S1`–`S5`).
- `output/run_output.txt`: Log kết quả chạy 34/34 checks.
- `screenshots/demo_output.png`: Ảnh chụp màn hình kết quả.
- `docs/Bao_Cao_Lab3_Logical_Clock.docx`: Báo cáo chi tiết bài thực hành.

### 3. Môi trường & Hướng dẫn cài đặt
- **Công nghệ sử dụng:** Python 3.8+ (thư viện chuẩn `threading`, `queue`, `unittest`) & Java JDK (phiên bản song song `LogicalClockSimulator.java`).
- **Cài đặt phụ thuộc:**
Không cần cài đặt thư viện ngoài (Python 3.8+ hoặc JDK 11+).

### 4. Cách thực thi (chạy) chương trình
```bash
# 1. Chạy kiểm thử toàn bộ 5 kịch bản (34/34 checks)
python run_lab.py

# 2. Chạy unit test
python test_lab.py -v

# 3. Chạy mô phỏng đa luồng ngẫu nhiên (Python hoặc Java)
python logical_clock_simulator.py
javac -encoding UTF-8 LogicalClockSimulator.java && java LogicalClockSimulator
```

### 5. Ảnh chụp màn hình kết quả chạy chương trình
![Kết quả chạy chương trình Lab 03](screenshots/demo_output.png)

### 6. Báo cáo thiết kế, Phân tích kỹ thuật & Kết quả kiểm thử
#### 6.1. Cơ chế cập nhật Lamport & Vector Clock
- **Kiến trúc truyền thông điệp:** 3 worker thread `P0, P1, P2` chỉ giữ thanh ghi đồng hồ cục bộ và trao đổi bản sao timestamp qua `queue.Queue` (Python) / `LinkedBlockingQueue` (Java), hoàn toàn không dùng biến trạng thái dùng chung.
- **Lamport Scalar Clock:** Sự kiện nội bộ/gửi tăng `L_i += 1`; sự kiện nhận tính `L_j = max(L_j, t_msg) + 1`. Chỉ đảm bảo chiều suy diễn một hướng: `a -> b => L(a) < L(b)`.
- **Vector Clock (mảng 3 phần tử):** Khi nhận thông điệp, lấy `VC_j[k] = max(VC_j[k], VC_msg[k])` cho mọi `k`, sau đó tăng `VC_j[j] += 1`. Cho phép phân biệt chính xác quan hệ nhân quả (`VC(a) < VC(b)`) và hai sự kiện đồng thời (`VC(a) || VC(b)` khi tồn tại cả vị trí lớn hơn và nhỏ hơn).

#### 6.2. Kết quả kiểm thử (`run_lab.py` & `test_lab.py`)
| Kịch bản | Nội dung kiểm chứng | Kết quả |
| :--- | :--- | :---: |
| **S1** | Chuỗi nhân quả `P0 -> P1 -> P2` (Lamport & Vector) | `7/7 PASS` |
| **S2** | Phát hiện xung đột đồng thời `P2 [0,0,1] \|\| P1 [2,1,0]` | `6/6 PASS` |
| **S3** | Lamport `max(L_j, t)+1` khi tiến trình chậm nhận tin | `7/7 PASS` |
| **S4** | Điểm mù Lamport (giá trị bằng nhau nhưng không có nhân quả) | `6/6 PASS` |
| **S5** | Bảo toàn quy tắc truyền nhận không chia sẻ bộ nhớ (`5/5` unittest) | `8/8 PASS` |

- Log đầy đủ của lần chạy kiểm thử gần nhất: [`output/run_output.txt`](output/run_output.txt)
- Báo cáo chi tiết định dạng Word đính kèm: [`docs/Bao_Cao_Lab3_Logical_Clock.docx`](docs/Bao_Cao_Lab3_Logical_Clock.docx)
