#!/usr/bin/env bash
# Chay toan bo bai lab 03 (Linux/macOS). Ket qua duoc ghi vao output/run_output.txt
set -e
cd "$(dirname "$0")"
python3 run_lab.py "$@"
