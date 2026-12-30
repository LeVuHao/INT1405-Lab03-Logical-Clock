# -*- coding: utf-8 -*-
"""
scenarios.py
Bộ kịch bản kiểm thử thực nghiệm (S1 - S5) cho Hệ thống Mô phỏng Đồng hồ Logic (Lab 03).
Mỗi kịch bản in trace chi tiết và các dòng [CHECK PASS] MUST / NEVER.
"""

import copy
import queue
import time
try:
    from .logical_clock_simulator import (
        NUM_PROCESSES,
        Message,
        Process,
        format_vector,
        safe_print,
        vc_concurrent,
        vc_leq,
        vc_less_than,
    )
except ImportError:
    from logical_clock_simulator import (
        NUM_PROCESSES,
        Message,
        Process,
        format_vector,
        safe_print,
        vc_concurrent,
        vc_leq,
        vc_less_than,
    )


class Checker:
    """Bộ kiểm tra xác nhận tự động các điều kiện MUST / NEVER."""

    def __init__(self):
        self.results = []  # list of (scenario_id, kind, desc, ok)
        self.scenario = ""

    def _emit(self, kind, desc, ok):
        self.results.append((self.scenario, kind, desc, ok))
        status = "PASS" if ok else "FAIL"
        print(f"  [CHECK {status}] {kind:<6} {desc}")

    def happens(self, desc, cond):
        """Điều PHẢI xảy ra (MUST)."""
        self._emit("MUST", desc, bool(cond))

    def never(self, desc, happened):
        """Điều KHÔNG ĐƯỢC PHÉP xảy ra (NEVER)."""
        self._emit("NEVER", desc, not happened)


def init_cluster(n=NUM_PROCESSES):
    """Khởi tạo mạng lưới Queue và N tiến trình độc lập."""
    queues = {}
    for sender in range(n):
        for receiver in range(n):
            if sender != receiver:
                queues[(sender, receiver)] = queue.Queue()
    processes = [Process(pid, n, queues) for pid in range(n)]
    return processes, queues


# =============================================================================
# KỊCH BẢN S1: Sự kiện cục bộ độc lập (Pure Local Events Progression)
# =============================================================================
def scenario_s1(chk: Checker):
    """
    S1: Các tiến trình chỉ thực thi tác vụ tính toán nội bộ (Rule 1).
    Không có thông điệp gửi/nhận.
    """
    print("--- [S1] TIẾN TRÌNH THỰC THI SỰ KIỆN NỘI BỘ THUẦN TÚY (RULE 1) ---")
    procs, _ = init_cluster(3)
    p0, p1, p2 = procs

    # P0 làm 3 sự kiện
    p0.do_internal_event()
    p0.do_internal_event()
    p0.do_internal_event()

    # P1 làm 2 sự kiện
    p1.do_internal_event()
    p1.do_internal_event()

    # P2 làm 1 sự kiện
    p2.do_internal_event()

    # Kiểm tra MUST
    chk.happens("Lamport Clock của P0 tăng đúng số sự kiện (L0 = 3)", p0.lamport_clock == 3)
    chk.happens("Vector Clock P0 chỉ tăng tại entry 0: [3, 0, 0]", p0.vector_clock == [3, 0, 0])
    chk.happens("Vector Clock P1 chỉ tăng tại entry 1: [0, 2, 0]", p1.vector_clock == [0, 2, 0])
    chk.happens("Vector Clock P2 chỉ tăng tại entry 2: [0, 0, 1]", p2.vector_clock == [0, 0, 1])

    # Sự kiện nội bộ của các process khác nhau là concurrent
    is_conc = vc_concurrent(p0.vector_clock, p1.vector_clock)
    chk.happens("Sự kiện giữa P0 và P1 là đồng thời (P0 || P1)", is_conc)

    # Kiểm tra NEVER
    p0_le_p1 = vc_leq(p0.vector_clock, p1.vector_clock)
    chk.never("P0 <= P1 khi cả hai chỉ chạy tác vụ nội bộ độc lập", p0_le_p1)
    chk.never("P1 <= P0 khi cả hai chỉ chạy tác vụ nội bộ độc lập", vc_leq(p1.vector_clock, p0.vector_clock))


# =============================================================================
# KỊCH BẢN S2: Truyền tin trực tiếp & Bước nhảy Lamport (Direct Message & Clock Jump)
# =============================================================================
def scenario_s2(chk: Checker):
    """
    S2: P0 thực hiện tính toán rồi gửi tin cho P1.
    P1 đang có đồng hồ nhỏ hơn sẽ nhảy vọt Lamport và merge Vector Clock.
    """
    print("\n--- [S2] GỬI NHẬN THÔNG ĐIỆP TRỰC TIẾP & BƯỚC NHẢY ĐỒNG HỒ (RULES 2 & 3) ---")
    procs, queues = init_cluster(3)
    p0, p1, p2 = procs

    # P0 làm 4 sự kiện cục bộ -> Lamport = 4, VC = [4, 0, 0]
    for _ in range(4):
        p0.do_internal_event()

    # P1 mới chỉ làm 1 sự kiện cục bộ -> Lamport = 1, VC = [0, 1, 0]
    p1.do_internal_event()

    # P0 gửi tin cho P1 (Event gửi thứ 5 của P0)
    p0.do_send_event(1)
    send_l0 = p0.lamport_clock  # = 5
    send_v0 = copy.deepcopy(p0.vector_clock)  # = [5, 0, 0]

    # P1 nhận tin từ P0
    p1_l_before = p1.lamport_clock  # = 1
    p1.do_receive_event()

    # Kiểm tra MUST
    chk.happens("P0 tăng đồng hồ trước khi gửi: L0=5, VC=[5, 0, 0]", send_l0 == 5 and send_v0 == [5, 0, 0])
    chk.happens("P1 nhảy vọt Lamport: L1 = max(1, 5) + 1 = 6", p1.lamport_clock == 6)
    chk.happens("P1 merge Vector Clock đúng: max([0,1,0], [5,0,0]) + entry[1] -> [5, 2, 0]", p1.vector_clock == [5, 2, 0])
    chk.happens("Quan hệ nhân quả nghiêm ngặt: send_event < recv_event", vc_less_than(send_v0, p1.vector_clock))

    # Kiểm tra NEVER
    chk.never("Lamport tại P1 không tăng hoặc nhỏ hơn sender (L_recv <= L_send)", p1.lamport_clock <= send_l0)
    chk.never("P1 không nhận thức được tiến trình của P0 (VC1[0] == 0)", p1.vector_clock[0] == 0)


# =============================================================================
# KỊCH BẢN S3: Tái hiện Trace mẫu Slide 53 & Phát hiện xung đột tự động
# =============================================================================
def scenario_s3(chk: Checker):
    """
    S3: Tái hiện chính xác trình tự tại Slide 53:
      [P0] LOCAL EVENT   | Lamport: 1 | Vector: [1, 0, 0]
      [P0] SEND MSG to P1| Lamport: 2 | Vector: [2, 0, 0]
      [P1] RECV MSG fr P0| Lamport: 3 | Vector: [2, 1, 0]
      [P2] LOCAL EVENT   | Lamport: 1 | Vector: [0, 0, 1]
      [P2] CONFLICT DETECTED with P1! Vector [0, 0, 1] || [2, 1, 0]
    """
    print("\n--- [S3] TÁI HIỆN TRACE BÀI GIẢNG SLIDE 53 & TỰ ĐỘNG PHÁT HIỆN CONFLICT ---")
    procs, queues = init_cluster(3)
    p0, p1, p2 = procs

    # 1. [P0] LOCAL EVENT
    p0.do_internal_event()
    chk.happens("P0 Local Event: Lamport = 1, Vector = [1, 0, 0]", p0.lamport_clock == 1 and p0.vector_clock == [1, 0, 0])

    # 2. [P0] SEND MSG to P1
    p0.do_send_event(1)
    chk.happens("P0 Send Msg: Lamport = 2, Vector = [2, 0, 0]", p0.lamport_clock == 2 and p0.vector_clock == [2, 0, 0])

    # 3. [P1] RECV MSG fr P0
    p1.do_receive_event()
    chk.happens("P1 Recv Msg: Lamport = 3, Vector = [2, 1, 0]", p1.lamport_clock == 3 and p1.vector_clock == [2, 1, 0])

    # 4. [P2] LOCAL EVENT
    p2.do_internal_event()
    chk.happens("P2 Local Event: Lamport = 1, Vector = [0, 0, 1]", p2.lamport_clock == 1 and p2.vector_clock == [0, 0, 1])

    # 5. So sánh P2 với P1
    is_conflict = vc_concurrent(p2.vector_clock, p1.vector_clock)
    if is_conflict:
        safe_print(
            f"[P2] [!] CONFLICT DETECTED with P1! "
            f"Vector {format_vector(p2.vector_clock)} || {format_vector(p1.vector_clock)}"
        )
    chk.happens("Phát hiện xung đột đồng thời Vector [0, 0, 1] || [2, 1, 0]", is_conflict)

    # Lamport Clock không thể phát hiện xung đột: L(P2)=1 < L(P1)=3 gây hiểu lầm là P2 xảy ra trước P1
    chk.happens("Lamport gán thứ tự sai lầm (L(P2) < L(P1)) trong khi thực tế chúng Concurrent", p2.lamport_clock < p1.lamport_clock)
    chk.never("Nhầm lẫn giữa đồng thời (concurrent) và có quan hệ nhân quả (causally related)", vc_leq(p2.vector_clock, p1.vector_clock) or vc_leq(p1.vector_clock, p2.vector_clock))


# =============================================================================
# KỊCH BẢN S4: Lan truyền quan hệ nhân quả bắc cầu (Transitive Causality P0 -> P1 -> P2)
# =============================================================================
def scenario_s4(chk: Checker):
    """
    S4: P0 gửi P1, P1 xử lý rồi gửi P2.
    Chứng minh tính chất bắc cầu: e_P0 -> e_P1 và e_P1 -> e_P2 => e_P0 -> e_P2.
    P2 học được lịch sử nhân quả của P0 thông qua P1 dù không nhận tin trực tiếp.
    """
    print("\n--- [S4] LAN TRUYỀN NHÂN QUẢ BẮC CẦU (TRANSITIVE CAUSALITY P0 -> P1 -> P2) ---")
    procs, queues = init_cluster(3)
    p0, p1, p2 = procs

    p0.do_internal_event()
    p0.do_send_event(1)
    e_p0_send = copy.deepcopy(p0.vector_clock)  # [2, 0, 0]

    p1.do_receive_event()  # P1: [2, 1, 0]
    p1.do_internal_event()  # P1: [2, 2, 0]
    p1.do_send_event(2)  # P1: [2, 3, 0]
    e_p1_send = copy.deepcopy(p1.vector_clock)

    p2.do_receive_event()  # P2: [2, 3, 1]

    chk.happens("P2 nhận biết được sự kiện của P0 gián tiếp qua P1 (VC2[0] = 2)", p2.vector_clock[0] == 2)
    chk.happens("P2 nhận biết được sự kiện của P1 (VC2[1] = 3)", p2.vector_clock[1] == 3)
    chk.happens("Bắc cầu toán học: e_p0 < e_p1", vc_less_than(e_p0_send, e_p1_send))
    chk.happens("Bắc cầu toán học: e_p1 < e_p2", vc_less_than(e_p1_send, p2.vector_clock))
    chk.happens("Bắc cầu toán học: e_p0 < e_p2 (không trực tiếp giao tiếp)", vc_less_than(e_p0_send, p2.vector_clock))

    chk.never("P2 và P0 bị đánh giá là Concurrent khi đã có đường truyền bắc cầu", vc_concurrent(e_p0_send, p2.vector_clock))


# =============================================================================
# KỊCH BẢN S5: Bộ kiểm thử đơn vị các toán tử so sánh Vector Clock (Unit Tests)
# =============================================================================
def scenario_s5(chk: Checker):
    """
    S5: Kiểm thử chuyên sâu 3 toán tử theo Slide 39: <=, <, ||.
    Bao gồm các trường hợp biên và kiểm chứng Deep Copy trên Message Queue.
    """
    print("\n--- [S5] KIỂM THỬ ĐƠN VỊ CÁC TOÁN TỬ SO SÁNH VECTOR CLOCK (UNIT TESTS) ---")

    # 1. Tính phản xạ: V <= V
    v_a = [2, 3, 1]
    chk.happens("Tính phản xạ: [2, 3, 1] <= [2, 3, 1]", vc_leq(v_a, v_a))
    chk.never("Toán tử strict less than vi phạm với chính nó: [2, 3, 1] < [2, 3, 1]", vc_less_than(v_a, v_a))

    # 2. Quan hệ nhân quả nghiêm ngặt: [1, 2, 1] < [2, 2, 1]
    v_b = [1, 2, 1]
    v_c = [2, 2, 1]
    chk.happens("Causal precedence: [1, 2, 1] < [2, 2, 1]", vc_less_than(v_b, v_c))
    chk.never("Đảo chiều so sánh: [2, 2, 1] <= [1, 2, 1]", vc_leq(v_c, v_b))

    # 3. Tính đối xứng của quan hệ đồng thời (Concurrent ||)
    v_d = [2, 0, 1]
    v_e = [1, 3, 0]
    chk.happens("Tính đối xứng: v_d || v_e", vc_concurrent(v_d, v_e))
    chk.happens("Tính đối xứng: v_e || v_d", vc_concurrent(v_e, v_d))

    # 4. Kiểm tra Deep Copy bảo toàn Message Queue
    original_vc = [5, 5, 5]
    msg = Message(sender_id=0, lamport_ts=5, vector_ts=original_vc)
    original_vc[0] = 999  # Giả định tiến trình bị thay đổi trạng thái sau khi gửi
    chk.happens("Message bảo vệ vector clock bằng Deep Copy (không bị ảnh hưởng bởi đột biến sau gửi)", msg.vector_ts[0] == 5)
    chk.never("Message bị rò rỉ bộ nhớ dùng chung (Shared Memory Leak)", msg.vector_ts[0] == 999)


SCENARIOS = [
    ("S1", "Sự kiện cục bộ độc lập (Rule 1 & Tính đồng thời)", scenario_s1),
    ("S2", "Gửi nhận thông điệp trực tiếp & Bước nhảy Lamport (Rules 2 & 3)", scenario_s2),
    ("S3", "Tái hiện Trace mẫu Slide 53 & Phát hiện xung đột tự động", scenario_s3),
    ("S4", "Lan truyền nhân quả bắc cầu (P0 -> P1 -> P2)", scenario_s4),
    ("S5", "Kiểm thử đơn vị các toán tử Vector Clock & Deep Copy", scenario_s5),
]
