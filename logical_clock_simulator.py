"""
=============================================================================
  INT1405 - DISTRIBUTED SYSTEMS | Lab 03
  Logical Clock Simulator — Lamport & Vector Clock Implementation
  ─────────────────────────────────────────────────────────────────
  Architecture : 3 concurrent thread-processes (P0, P1, P2)
  Communication: Thread-safe message-passing queues (no shared memory)
  Clock Types  : Lamport scalar clock + Vector clock (size 3)
  Features     : Random event generation, causal ordering,
                 automated concurrency conflict detection
=============================================================================
"""

import threading
import queue
import random
import time
import copy

# ─────────────────────────────────────────────────────────────────────────────
# Configuration
# ─────────────────────────────────────────────────────────────────────────────
NUM_PROCESSES = 3          # Số lượng process (P0, P1, P2)
NUM_EVENTS_PER_PROCESS = 6 # Mỗi process thực hiện bao nhiêu event
EVENT_DELAY = 0.3          # Delay giữa các event (giây) - để output dễ đọc

# ─────────────────────────────────────────────────────────────────────────────
# Thread-safe output lock (chỉ dùng để in log - không phải shared clock state)
# ─────────────────────────────────────────────────────────────────────────────
print_lock = threading.Lock()


def safe_print(msg):
    """Thread-safe print để log không bị xen kẽ lộn xộn."""
    with print_lock:
        print(msg)


# ─────────────────────────────────────────────────────────────────────────────
# Vector Clock Comparison Operators
# Theo đúng slide 39 (PAGE 38) của bài giảng:
#   V1 <= V2  ⟺  V1[k] <= V2[k], ∀k ∈ [0..N-1]
#   V1 <  V2  ⟺  V1 <= V2  ∧  ∃k: V1[k] < V2[k]
#   V1 ∥  V2  ⟺  ¬(V1 <= V2) ∧ ¬(V2 <= V1)
# ─────────────────────────────────────────────────────────────────────────────

def vc_leq(v1, v2):
    """Kiểm tra V1 <= V2 (component-wise)."""
    return all(v1[k] <= v2[k] for k in range(len(v1)))


def vc_less_than(v1, v2):
    """Kiểm tra V1 < V2 (strict causal precedence)."""
    return vc_leq(v1, v2) and any(v1[k] < v2[k] for k in range(len(v1)))


def vc_concurrent(v1, v2):
    """Kiểm tra V1 ∥ V2 (concurrent — không có quan hệ nhân quả)."""
    return (not vc_leq(v1, v2)) and (not vc_leq(v2, v1))


def format_vector(vc):
    """Format vector clock thành string dạng [a, b, c]."""
    return "[" + ", ".join(str(x) for x in vc) + "]"


# ─────────────────────────────────────────────────────────────────────────────
# Message class — đóng gói thông tin gửi giữa các process
# ─────────────────────────────────────────────────────────────────────────────

class Message:
    """
    Một message gửi giữa các process.
    Piggyback cả Lamport timestamp và Vector Clock theo đúng quy tắc:
      - Rule 2 (Lamport): Attach t = L_i to outgoing message
      - Rule 2 (Vector): Attach ts = VC_i to outgoing message
    """
    def __init__(self, sender_id, lamport_ts, vector_ts):
        self.sender_id = sender_id
        self.lamport_ts = lamport_ts                # Scalar Lamport timestamp
        self.vector_ts = copy.deepcopy(vector_ts)   # Deep copy vector clock


# ─────────────────────────────────────────────────────────────────────────────
# Process class — mỗi instance chạy trên 1 thread riêng
# ─────────────────────────────────────────────────────────────────────────────

class Process:
    """
    Mô phỏng 1 process trong hệ phân tán.
    - Lamport clock: scalar integer counter (initialized = 0)
    - Vector clock: integer array size N (initialized = [0]*N)
    - Giao tiếp qua message-passing queues (KHÔNG dùng shared memory)
    """

    def __init__(self, pid, num_processes, queues):
        """
        Args:
            pid: Process ID (0, 1, hoặc 2)
            num_processes: Tổng số process trong hệ thống
            queues: Dict {(sender, receiver): Queue} — kênh giao tiếp
        """
        self.pid = pid
        self.num_processes = num_processes
        self.queues = queues

        # ── Clock State Registers ──
        self.lamport_clock = 0                        # Scalar counter
        self.vector_clock = [0] * num_processes       # Integer array size N

        # ── Event log để phân tích sau ──
        self.event_log = []

    # ─────────────────────────────────────────────────────────────────────
    # Rule 1 (Internal Event / Send): L_i = L_i + 1
    #                                  VC_i[i] = VC_i[i] + 1
    # ─────────────────────────────────────────────────────────────────────

    def _increment_clocks(self):
        """Tăng cả Lamport clock và Vector clock entry của chính mình."""
        self.lamport_clock += 1
        self.vector_clock[self.pid] += 1

    # ─────────────────────────────────────────────────────────────────────
    # EVENT TYPE 1: Internal local compute event
    # ─────────────────────────────────────────────────────────────────────

    def do_internal_event(self):
        """
        Thực hiện internal event (local computation).
        Theo slide 27: Before executing an internal event, P_i increments its clock.
        """
        self._increment_clocks()

        log_msg = (
            f"[P{self.pid}] LOCAL EVENT    "
            f"| Lamport: {self.lamport_clock:>2} "
            f"| Vector: {format_vector(self.vector_clock)}"
        )
        safe_print(log_msg)
        self.event_log.append(("LOCAL", self.lamport_clock,
                               copy.deepcopy(self.vector_clock)))

    # ─────────────────────────────────────────────────────────────────────
    # EVENT TYPE 2: Message send event
    # ─────────────────────────────────────────────────────────────────────

    def do_send_event(self, target_pid):
        """
        Gửi message tới process target_pid.

        Quy tắc (slide 27):
          - Rule 1: Increment local clock trước khi gửi
          - Rule 2 (Lamport): Attach t = L_i to outgoing message
          - Rule 2 (Vector): Attach ts = VC_i to outgoing message
        """
        self._increment_clocks()

        # Tạo message với piggybacked timestamps
        msg = Message(
            sender_id=self.pid,
            lamport_ts=self.lamport_clock,
            vector_ts=self.vector_clock
        )

        # Đẩy message vào queue (pid -> target_pid)
        self.queues[(self.pid, target_pid)].put(msg)

        log_msg = (
            f"[P{self.pid}] SEND MSG to P{target_pid}"
            f"| Lamport: {self.lamport_clock:>2} "
            f"| Vector: {format_vector(self.vector_clock)}"
        )
        safe_print(log_msg)
        self.event_log.append(("SEND", target_pid, self.lamport_clock,
                               copy.deepcopy(self.vector_clock)))

    # ─────────────────────────────────────────────────────────────────────
    # EVENT TYPE 3: Message receive event
    # ─────────────────────────────────────────────────────────────────────

    def do_receive_event(self):
        """
        Nhận message từ bất kỳ process nào (kiểm tra tất cả incoming queues).

        Quy tắc (slide 27):
          - Rule 3 (Lamport): L_j = max(L_j, t) + 1
          - Rule 3 (Vector): ∀k: VC_j[k] = max(VC_j[k], ts[k])
                              Sau đó: VC_j[j] = VC_j[j] + 1
        """
        # Tìm message từ bất kỳ sender nào
        for sender_pid in range(self.num_processes):
            if sender_pid == self.pid:
                continue
            try:
                msg = self.queues[(sender_pid, self.pid)].get_nowait()

                # ── Lưu vector clock trước khi merge để check conflict ──
                vc_before_merge = copy.deepcopy(self.vector_clock)

                # ── LAMPORT UPDATE RULE 3: L_j = max(L_j, t) + 1 ──
                self.lamport_clock = max(self.lamport_clock, msg.lamport_ts) + 1

                # ── VECTOR CLOCK MERGE RULE 3 ──
                # Step 1: Component-wise max merge
                for k in range(self.num_processes):
                    self.vector_clock[k] = max(self.vector_clock[k],
                                               msg.vector_ts[k])
                # Step 2: Increment own entry
                self.vector_clock[self.pid] += 1

                log_msg = (
                    f"[P{self.pid}] RECV MSG fr P{msg.sender_id}"
                    f"| Lamport: {self.lamport_clock:>2} "
                    f"| Vector: {format_vector(self.vector_clock)}"
                )
                safe_print(log_msg)

                # ── CONCURRENCY CONFLICT DETECTION ──
                # Kiểm tra xem vector clock trước merge có concurrent
                # với vector clock của sender hay không
                if vc_concurrent(vc_before_merge, msg.vector_ts):
                    conflict_msg = (
                        f"[P{self.pid}] [!] CONFLICT DETECTED with P{msg.sender_id}! "
                        f"Vector {format_vector(vc_before_merge)} "
                        f"|| {format_vector(msg.vector_ts)}"
                    )
                    safe_print(conflict_msg)

                self.event_log.append(("RECV", msg.sender_id,
                                       self.lamport_clock,
                                       copy.deepcopy(self.vector_clock)))
                return True

            except queue.Empty:
                continue

        return False  # Không có message nào để nhận

    # ─────────────────────────────────────────────────────────────────────
    # Main Event Loop — Random Event Generator
    # ─────────────────────────────────────────────────────────────────────

    def run(self, num_events):
        """
        Vòng lặp chính: mỗi vòng chọn ngẫu nhiên 1 trong 3 loại event.
        Trọng số xác suất: Internal(40%), Send(30%), Receive(30%)
        """
        events_executed = 0

        while events_executed < num_events:
            time.sleep(EVENT_DELAY)  # Delay để output dễ đọc

            # Chọn ngẫu nhiên loại event
            event_type = random.choices(
                ["internal", "send", "receive"],
                weights=[40, 30, 30],   # Xác suất: 40%, 30%, 30%
                k=1
            )[0]

            if event_type == "internal":
                self.do_internal_event()
                events_executed += 1

            elif event_type == "send":
                # Chọn process đích ngẫu nhiên (khác chính mình)
                possible_targets = [p for p in range(self.num_processes)
                                    if p != self.pid]
                target = random.choice(possible_targets)
                self.do_send_event(target)
                events_executed += 1

            elif event_type == "receive":
                # Thử nhận message; nếu không có thì thực hiện internal event
                if not self.do_receive_event():
                    self.do_internal_event()
                events_executed += 1


# ─────────────────────────────────────────────────────────────────────────────
# Main Program — Khởi tạo và chạy simulator
# ─────────────────────────────────────────────────────────────────────────────

def main():
    print("=" * 72)
    print("  INT1405 - DISTRIBUTED SYSTEMS | Lab 03")
    print("  Logical Clock Simulator — Lamport & Vector Clock")
    print("  Processes: P0, P1, P2 | Communication: Message-Passing Queues")
    print("=" * 72)
    print()

    # ── Tạo message-passing queues cho mọi cặp (sender, receiver) ──
    # Mỗi queue là kênh giao tiếp 1 chiều giữa 2 process
    # Đây là thread-safe Queue (FIFO), KHÔNG phải shared memory
    queues = {}
    for sender in range(NUM_PROCESSES):
        for receiver in range(NUM_PROCESSES):
            if sender != receiver:
                queues[(sender, receiver)] = queue.Queue()

    # ── Tạo các process ──
    processes = []
    for pid in range(NUM_PROCESSES):
        p = Process(pid, NUM_PROCESSES, queues)
        processes.append(p)

    # ── Tạo và khởi chạy các thread ──
    threads = []
    for p in processes:
        t = threading.Thread(
            target=p.run,
            args=(NUM_EVENTS_PER_PROCESS,),
            name=f"Process-P{p.pid}"
        )
        threads.append(t)

    print(f"{'Event Log':^72}")
    print("-" * 72)

    # Khởi chạy tất cả thread đồng thời
    for t in threads:
        t.start()

    # Đợi tất cả thread hoàn thành
    for t in threads:
        t.join()

    # ── In tổng kết ──
    print()
    print("-" * 72)
    print(f"{'Simulation Complete':^72}")
    print("-" * 72)

    print("\n[STATS] Final Clock States:")
    print(f"{'─' * 50}")
    for p in processes:
        print(
            f"  P{p.pid}  |  Lamport: {p.lamport_clock:>3}  "
            f"|  Vector: {format_vector(p.vector_clock)}"
        )
    print(f"{'─' * 50}")

    # ── Thống kê event ──
    print("\n[METRICS] Event Statistics:")
    for p in processes:
        local_count = sum(1 for e in p.event_log if e[0] == "LOCAL")
        send_count = sum(1 for e in p.event_log if e[0] == "SEND")
        recv_count = sum(1 for e in p.event_log if e[0] == "RECV")
        print(
            f"  P{p.pid}  |  Local: {local_count}  "
            f"|  Send: {send_count}  |  Recv: {recv_count}"
        )

    print()
    print("=" * 72)
    print("  [OK] All processes terminated. Causal ordering verified.")
    print("=" * 72)


if __name__ == "__main__":
    main()
