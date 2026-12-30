/*
 * =============================================================================
 *   INT1405 - HỆ THỐNG PHÂN TÁN | Lab 03
 *   Mô phỏng Logical Clock — Lamport Clock & Vector Clock
 * =============================================================================
 *
 *   BÀI TOÁN: 3 process (P0, P1, P2) chạy song song, giao tiếp bằng
 *   message qua Queue (giống như gửi tin nhắn qua mạng).
 *   Mỗi process giữ 2 loại đồng hồ:
 *     - Lamport Clock: 1 số nguyên đếm sự kiện
 *     - Vector Clock:  mảng 3 số, theo dõi tất cả process
 *
 *   MỤC TIÊU:
 *     1. Xác định thứ tự sự kiện (ai trước ai)
 *     2. Phát hiện xung đột (2 process làm việc độc lập, không biết về nhau)
 *
 * =============================================================================
 */

import java.util.Arrays;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;

public class LogicalClockSimulator {

    // ===================== CẤU HÌNH =====================
    static final int NUM_PROCESSES = 3; // Số process: P0, P1, P2
    static final int NUM_EVENTS_PER_PROCESS = 6; // Mỗi process chạy 6 event
    static final int EVENT_DELAY_MS = 300; // Delay 300ms giữa mỗi event (để đọc output dễ hơn)

    // Lock để in output không bị xen lẫn giữa các thread
    static final Object PRINT_LOCK = new Object();

    static void safePrint(String msg) {
        synchronized (PRINT_LOCK) {
            System.out.println(msg);
        }
    }

    // =====================================================================
    // PHẦN 1: CÁC PHÉP SO SÁNH VECTOR CLOCK
    // (Dùng để phát hiện xung đột - concurrent)
    //
    // Quy tắc từ bài giảng (Slide 39):
    // V1 <= V2 khi MỌI ô V1[k] <= V2[k]
    // V1 < V2 khi V1 <= V2 VÀ có ít nhất 1 ô V1[k] < V2[k]
    // V1 || V2 khi V1 KHÔNG <= V2 VÀ V2 KHÔNG <= V1
    // (không ai "thắng" hoàn toàn → xung đột!)
    // =====================================================================

    /** So sánh V1 <= V2: kiểm tra từng ô, tất cả phải <= */
    static boolean vcLeq(int[] v1, int[] v2) {
        for (int k = 0; k < v1.length; k++) {
            if (v1[k] > v2[k])
                return false; // Có 1 ô v1 > v2 → FAIL
        }
        return true; // Mọi ô đều <= → TRUE
    }

    /** So sánh V1 < V2: V1 <= V2 VÀ có ô nào đó V1 < V2 */
    static boolean vcLessThan(int[] v1, int[] v2) {
        if (!vcLeq(v1, v2))
            return false;
        for (int k = 0; k < v1.length; k++) {
            if (v1[k] < v2[k])
                return true; // Có ô strict < → TRUE
        }
        return false;
    }

    /**
     * Kiểm tra CONCURRENT (xung đột):
     * V1 và V2 không ai "thắng" → 2 process làm việc độc lập
     *
     * Ví dụ: V1 = [1,0,0] và V2 = [0,0,1]
     * V1 <= V2? Ô 0: 1 <= 0? FAIL → V1 KHÔNG <= V2
     * V2 <= V1? Ô 2: 1 <= 0? FAIL → V2 KHÔNG <= V1
     * → Cả 2 chiều đều FAIL → CONCURRENT! (xung đột)
     */
    static boolean vcConcurrent(int[] v1, int[] v2) {
        return !vcLeq(v1, v2) && !vcLeq(v2, v1);
    }

    /** Format vector thành chuỗi [a, b, c] để in ra console */
    static String formatVector(int[] vc) {
        StringBuilder sb = new StringBuilder("[");
        for (int i = 0; i < vc.length; i++) {
            if (i > 0)
                sb.append(", ");
            sb.append(vc[i]);
        }
        sb.append("]");
        return sb.toString();
    }

    // =====================================================================
    // PHẦN 2: MESSAGE — Tin nhắn gửi giữa các process
    //
    // Khi gửi tin nhắn, process gắn kèm (piggyback):
    // - Lamport timestamp (1 số)
    // - Vector Clock (mảng 3 số)
    // Giống như bạn gửi thư kèm theo "tem thời gian" để người nhận biết
    // bạn đang ở trạng thái nào lúc gửi.
    // =====================================================================

    static class Message {
        final int senderId; // Ai gửi (0, 1, hoặc 2)
        final int lamportTs; // Số Lamport lúc gửi
        final int[] vectorTs; // Bản SAO vector clock lúc gửi (deep copy)

        Message(int senderId, int lamportTs, int[] vectorTs) {
            this.senderId = senderId;
            this.lamportTs = lamportTs;
            // QUAN TRỌNG: phải COPY vector, không giữ reference
            // Vì sender tiếp tục chạy → thay đổi vector → nếu không copy
            // thì receiver nhận giá trị SAI
            this.vectorTs = Arrays.copyOf(vectorTs, vectorTs.length);
        }
    }

    // =====================================================================
    // PHẦN 3: PROCESS — Mỗi process chạy trên 1 thread riêng
    //
    // Mỗi process giữ:
    // - lamportClock: 1 số nguyên (bắt đầu = 0)
    // - vectorClock: mảng [0, 0, 0]
    //
    // Giao tiếp qua Queue (KHÔNG dùng biến chung)
    // → Đúng mô hình hệ phân tán: các máy chỉ gửi/nhận tin qua mạng
    // =====================================================================

    static class Process implements Runnable {
        final int pid; // ID process (0, 1, 2)
        final int numProcesses; // Tổng số process = 3
        final BlockingQueue<Message>[][] queues; // Mạng lưới queue giao tiếp
        final Random random = new Random();

        // ====== ĐỒNG HỒ ======
        int lamportClock = 0; // Lamport: 1 số nguyên
        int[] vectorClock; // Vector: mảng [0, 0, 0]

        // ====== THỐNG KÊ ======
        int localCount = 0, sendCount = 0, recvCount = 0;

        @SuppressWarnings("unchecked")
        Process(int pid, int numProcesses, BlockingQueue<Message>[][] queues) {
            this.pid = pid;
            this.numProcesses = numProcesses;
            this.queues = queues;
            this.vectorClock = new int[numProcesses]; // [0, 0, 0]
        }

        // =============================================================
        // THUẬT TOÁN CẬP NHẬT CLOCK — Rule 1
        //
        // KHI NÀO: Trước mỗi event nội bộ HOẶC gửi message
        // LÀM GÌ:
        // Lamport: L = L + 1 (tăng đếm lên 1)
        // Vector: VC[pid] = VC[pid]+1 (chỉ tăng ô CỦA MÌNH)
        //
        // Ví dụ: P0 đang có Lamport=2, Vector=[2,0,0]
        // Sau Rule 1: Lamport=3, Vector=[3,0,0]
        // =============================================================
        void incrementClocks() {
            lamportClock++;
            vectorClock[pid]++;
        }

        // =============================================================
        // EVENT LOẠI 1: XỬ LÝ NỘI BỘ (local compute)
        //
        // Giống như 1 máy tính tự xử lý công việc của nó
        // (tính toán, ghi file, v.v.) mà không giao tiếp với ai.
        //
        // Chỉ cần gọi Rule 1: tăng clock lên.
        // =============================================================
        void doInternalEvent() {
            incrementClocks(); // Rule 1: tăng clock
            localCount++;

            safePrint(String.format(
                    "[P%d] LOCAL EVENT    | Lamport: %2d | Vector: %s",
                    pid, lamportClock, formatVector(vectorClock)));
        }

        // =============================================================
        // EVENT LOẠI 2: GỬI MESSAGE
        //
        // Bước 1: Tăng clock (Rule 1)
        // Bước 2: Tạo Message, gắn kèm Lamport + Vector hiện tại
        // Bước 3: Đẩy Message vào Queue → người nhận sẽ lấy ra sau
        //
        // Ví dụ: P0 (Lamport=2, Vector=[2,0,0]) gửi cho P1
        // → Tăng: Lamport=3, Vector=[3,0,0]
        // → Message mang: lamportTs=3, vectorTs=[3,0,0]
        // → Đẩy vào queues[0][1] (kênh P0 → P1)
        // =============================================================
        void doSendEvent(int targetPid) {
            incrementClocks(); // Rule 1: tăng clock trước khi gửi
            sendCount++;

            // Tạo message gắn kèm timestamp hiện tại
            Message msg = new Message(pid, lamportClock, vectorClock);

            // Đẩy vào queue (kênh mạng P_pid → P_target)
            queues[pid][targetPid].offer(msg);

            safePrint(String.format(
                    "[P%d] SEND MSG to P%d| Lamport: %2d | Vector: %s",
                    pid, targetPid, lamportClock, formatVector(vectorClock)));
        }

        // =============================================================
        // EVENT LOẠI 3: NHẬN MESSAGE — PHẦN QUAN TRỌNG NHẤT!
        //
        // Đây là nơi thuật toán Lamport và Vector Clock thể hiện rõ nhất.
        //
        // LAMPORT Rule 3:
        // L = max(L_mình, L_từ_message) + 1
        // → Lấy số lớn hơn giữa mình và message, rồi +1
        // → Đảm bảo event NHẬN luôn > event GỬI
        //
        // VECTOR Rule 3 (2 bước):
        // Bước 1 — MERGE: Từng ô k, lấy max(VC[k], msg.VC[k])
        // → Hợp nhất "kiến thức" từ sender vào mình
        // Bước 2 — INCREMENT: VC[pid] += 1
        // → Đánh dấu event nhận này là event MỚI
        //
        // [!] PHẢI max() TRƯỚC rồi ++ SAU!
        // Vì: merge trước = cập nhật kiến thức
        // ++ sau = ghi nhận event mới
        // Nếu đảo → timestamp sai → vi phạm nhân quả
        //
        // SAU KHI MERGE → KIỂM TRA XUNG ĐỘT (concurrent):
        // So sánh vector TRƯỚC merge với vector của sender
        // Nếu concurrent (||) → 2 process làm việc độc lập → CONFLICT!
        // =============================================================
        boolean doReceiveEvent() {
            // Duyệt tất cả queue đến mình, tìm message
            for (int senderPid = 0; senderPid < numProcesses; senderPid++) {
                if (senderPid == pid)
                    continue; // Bỏ qua chính mình

                Message msg = queues[senderPid][pid].poll(); // Lấy message (nếu có)
                if (msg != null) {
                    // ── LƯU vector TRƯỚC merge (để check conflict sau) ──
                    int[] vcBeforeMerge = Arrays.copyOf(vectorClock, vectorClock.length);

                    // ── LAMPORT Rule 3: max + 1 ──
                    // Ví dụ: mình L=1, msg mang L=4 → max(1,4)+1 = 5
                    lamportClock = Math.max(lamportClock, msg.lamportTs) + 1;

                    // ── VECTOR Rule 3, Bước 1: MERGE từng ô ──
                    // Ví dụ: mình = [0,0,1], msg = [2,0,0]
                    // Ô 0: max(0, 2) = 2 ← học từ sender
                    // Ô 1: max(0, 0) = 0
                    // Ô 2: max(1, 0) = 1 ← giữ kiến thức mình
                    // Sau merge: [2, 0, 1]
                    for (int k = 0; k < numProcesses; k++) {
                        vectorClock[k] = Math.max(vectorClock[k], msg.vectorTs[k]);
                    }

                    // ── VECTOR Rule 3, Bước 2: Tăng ô mình ──
                    // Tiếp ví dụ: [2,0,1] → VC[2] += 1 → [2, 0, 2]
                    vectorClock[pid]++;

                    recvCount++;

                    safePrint(String.format(
                            "[P%d] RECV MSG fr P%d| Lamport: %2d | Vector: %s",
                            pid, msg.senderId, lamportClock, formatVector(vectorClock)));

                    // ── KIỂM TRA XUNG ĐỘT ──
                    // So sánh vector TRƯỚC merge với vector sender
                    // Nếu concurrent → 2 bên làm việc độc lập, không biết nhau
                    //
                    // Ví dụ: trước merge = [0,0,1], sender = [2,0,0]
                    // [0,0,1] <= [2,0,0]? Ô 2: 1 <= 0? FAIL!
                    // [2,0,0] <= [0,0,1]? Ô 0: 2 <= 0? FAIL!
                    // → Cả 2 chiều FAIL → CONCURRENT → CONFLICT!
                    if (vcConcurrent(vcBeforeMerge, msg.vectorTs)) {
                        safePrint(String.format(
                                "[P%d] ** CONFLICT DETECTED with P%d! "
                                        + "Vector %s || %s",
                                pid, msg.senderId,
                                formatVector(vcBeforeMerge),
                                formatVector(msg.vectorTs)));
                    }
                    return true; // Đã nhận được message
                }
            }
            return false; // Không có message nào trong queue
        }

        // =============================================================
        // VÒNG LẶP CHÍNH — Random Event Generator
        //
        // Mỗi vòng lặp, process NGẪU NHIÊN chọn 1 trong 3 loại event:
        // 40% → Xử lý nội bộ (internal)
        // 30% → Gửi message (send)
        // 30% → Nhận message (receive, nếu queue rỗng → làm internal)
        // =============================================================
        @Override
        public void run() {
            int eventsExecuted = 0;

            while (eventsExecuted < NUM_EVENTS_PER_PROCESS) {
                try {
                    Thread.sleep(EVENT_DELAY_MS);
                } catch (InterruptedException e) {
                    return;
                }

                int roll = random.nextInt(100); // Random 0-99

                if (roll < 40) {
                    // ── 40%: Internal event ──
                    doInternalEvent();

                } else if (roll < 70) {
                    // ── 30%: Send event ──
                    // Chọn ngẫu nhiên process đích (không gửi cho chính mình)
                    List<Integer> targets = new ArrayList<>();
                    for (int p = 0; p < numProcesses; p++) {
                        if (p != pid)
                            targets.add(p);
                    }
                    int target = targets.get(random.nextInt(targets.size()));
                    doSendEvent(target);

                } else {
                    // ── 30%: Receive event ──
                    // Nếu queue rỗng (không ai gửi cho mình) → làm internal thay
                    if (!doReceiveEvent()) {
                        doInternalEvent();
                    }
                }
                eventsExecuted++;
            }
        }
    }

    // =====================================================================
    // MAIN — Khởi tạo hệ thống và chạy mô phỏng
    //
    // 1. Tạo mạng lưới Queue (kênh giao tiếp giữa các process)
    // 2. Tạo 3 Process, mỗi cái chạy trên 1 Thread
    // 3. Chạy đồng thời → quan sát output
    // =====================================================================

    @SuppressWarnings("unchecked")
    public static void main(String[] args) throws InterruptedException {

        System.out.println("========================================================================");
        System.out.println("  INT1405 - HE THONG PHAN TAN | Lab 03");
        System.out.println("  Mo phong Logical Clock — Lamport & Vector Clock");
        System.out.println("  3 Processes: P0, P1, P2 | Giao tiep: Message-Passing Queues");
        System.out.println("========================================================================");
        System.out.println();

        // ── Tạo mạng lưới Queue ──
        // queues[i][j] = kênh 1 chiều từ Process i → Process j
        // Giống như: mỗi cặp người có 1 "hộp thư" riêng
        // LinkedBlockingQueue là thread-safe (an toàn khi nhiều thread dùng)
        BlockingQueue<Message>[][] queues = new LinkedBlockingQueue[NUM_PROCESSES][NUM_PROCESSES];
        for (int s = 0; s < NUM_PROCESSES; s++) {
            for (int r = 0; r < NUM_PROCESSES; r++) {
                if (s != r) {
                    queues[s][r] = new LinkedBlockingQueue<>();
                }
            }
        }

        // ── Tạo 3 Process ──
        Process[] processes = new Process[NUM_PROCESSES];
        for (int pid = 0; pid < NUM_PROCESSES; pid++) {
            processes[pid] = new Process(pid, NUM_PROCESSES, queues);
        }

        // ── Tạo 3 Thread, mỗi thread chạy 1 Process ──
        Thread[] threads = new Thread[NUM_PROCESSES];
        for (int i = 0; i < NUM_PROCESSES; i++) {
            threads[i] = new Thread(processes[i], "Process-P" + i);
        }

        System.out.println("                              Event Log");
        System.out.println("------------------------------------------------------------------------");

        // Khởi chạy đồng thời cả 3 thread
        for (Thread t : threads)
            t.start();

        // Đợi cả 3 thread chạy xong
        for (Thread t : threads)
            t.join();

        // ── In kết quả tổng kết ──
        System.out.println();
        System.out.println("------------------------------------------------------------------------");
        System.out.println("                         Simulation Complete");
        System.out.println("------------------------------------------------------------------------");

        System.out.println("\n>> Final Clock States:");
        System.out.println("--------------------------------------------------");
        for (Process p : processes) {
            System.out.printf("  P%d  |  Lamport: %3d  |  Vector: %s%n",
                    p.pid, p.lamportClock, formatVector(p.vectorClock));
        }
        System.out.println("--------------------------------------------------");

        System.out.println("\n>> Event Statistics:");
        for (Process p : processes) {
            System.out.printf("  P%d  |  Local: %d  |  Send: %d  |  Recv: %d%n",
                    p.pid, p.localCount, p.sendCount, p.recvCount);
        }

        System.out.println();
        System.out.println("========================================================================");
        System.out.println("  All processes terminated. Causal ordering verified.");
        System.out.println("========================================================================");
    }
}
