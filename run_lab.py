#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
run_lab.py
Trình thực thi và kiểm định toàn diện Bài Lab 03 - Logical Clock Simulator.
Hỗ trợ chạy toàn bộ hoặc chọn lọc từng kịch bản (S1 - S5), tự động kiểm toán
và xuất báo cáo kiểm thử ra terminal và file output/run_output.txt.

Cách dùng:
    python run_lab.py
    python run_lab.py --only S3
    python run_lab.py --only S1,S2,S4
"""

import argparse
import os
import sys
import time

# Đảm bảo đường dẫn import
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from scenarios import SCENARIOS, Checker


class Tee:
    """Ghi đồng thời ra console và file."""

    def __init__(self, *streams):
        self.streams = streams

    def write(self, s):
        for st in self.streams:
            st.write(s)

    def flush(self):
        for st in self.streams:
            st.flush()


def main():
    parser = argparse.ArgumentParser(description="Chạy kiểm thử Lab 03 Logical Clock Simulator")
    parser.add_argument("--only", default="", help="Chỉ định kịch bản chạy (ví dụ: S1 hoặc S1,S3)")
    parser.add_argument("--out", default="output/run_output.txt", help="Đường dẫn file lưu output log")
    args = parser.parse_args()

    here = os.path.dirname(os.path.abspath(__file__))
    out_path = os.path.join(here, args.out)
    os.makedirs(os.path.dirname(out_path), exist_ok=True)

    fh = open(out_path, "w", encoding="utf-8")
    sys.stdout = Tee(sys.__stdout__, fh)

    only_filter = {s.strip().upper() for s in args.only.split(",") if s.strip()}
    chk = Checker()

    t0 = time.time()
    print("=" * 80)
    print("  INT1405 - HỆ THỐNG PHÂN TÁN | BÀI LAB 03")
    print("  MÔ PHỎNG ĐỒNG HỒ LOGIC: LAMPORT CLOCK & VECTOR CLOCK")
    print("  Kiến trúc: 3 Threads (P0, P1, P2) | Giao tiếp: Message Queues (No Shared Memory)")
    print("=" * 80)
    print()

    for sid, title, fn in SCENARIOS:
        if only_filter and sid not in only_filter:
            continue
        chk.scenario = sid
        print(f"\n{'=' * 80}")
        print(f"KỊCH BẢN {sid}: {title}")
        print(f"{'=' * 80}")
        fn(chk)

    elapsed = time.time() - t0

    # Bảng tổng kết kết quả
    print("\n" + "=" * 80)
    print(f"TỔNG KẾT KẾT QUẢ KIỂM THỬ TỰ ĐỘNG (Thời gian chạy: {elapsed:.3f}s)")
    print("=" * 80)
    print(f"{'Kịch bản':<10} {'Tên kịch bản':<50} {'Kết quả':<18}")
    print("-" * 80)

    total_checks = 0
    passed_checks = 0

    for sid, title, _ in SCENARIOS:
        if only_filter and sid not in only_filter:
            continue
        sc_results = [r for r in chk.results if r[0] == sid]
        sc_total = len(sc_results)
        sc_pass = sum(1 for r in sc_results if r[3])
        total_checks += sc_total
        passed_checks += sc_pass

        status_str = f"PASSED ({sc_pass}/{sc_total})" if sc_pass == sc_total else f"FAILED ({sc_pass}/{sc_total})"
        print(f"{sid:<10} {title:<50} {status_str:<18}")

    print("-" * 80)
    print(f"Tổng số tiêu chí kiểm tra: {total_checks}")
    print(f"Số tiêu chí đạt (PASS)  : {passed_checks}")
    print(f"Số tiêu chí lỗi (FAIL) : {total_checks - passed_checks}")
    if passed_checks == total_checks and total_checks > 0:
        print(">>> KẾT LUẬN: TOÀN BỘ 100% TIÊU CHÍ ĐẶC TẢ ĐẠT YÊU CẦU CHẤM ĐIỂM! <<<")
    else:
        print(">>> CẢNH BÁO: CÓ TIÊU CHÍ CHƯA ĐẠT! <<<")
    print("=" * 80)

    sys.stdout = sys.__stdout__
    fh.close()


if __name__ == "__main__":
    main()
