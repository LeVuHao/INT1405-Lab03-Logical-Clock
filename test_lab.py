#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
test_lab.py
Unit tests cho Lab 03 - Logical Clock Simulator.
Mỗi kịch bản S1 - S5 là một unit test độc lập; mọi [CHECK] phải PASS.
"""

import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from scenarios import SCENARIOS, Checker


class TestLogicalClockScenarios(unittest.TestCase):
    """Bộ unit tests tự động cho các kịch bản Lab 03."""


def _make_test(sid, title, fn):
    def test_method(self):
        chk = Checker()
        chk.scenario = sid
        fn(chk)
        failed_checks = [r for r in chk.results if not r[3]]
        self.assertEqual(failed_checks, [], f"Kịch bản {sid} có kiểm tra thất bại: {failed_checks}")

    test_method.__doc__ = f"Kiểm thử kịch bản {sid}: {title}"
    return test_method


for sid, title, fn in SCENARIOS:
    setattr(TestLogicalClockScenarios, f"test_{sid}", _make_test(sid, title, fn))

if __name__ == "__main__":
    unittest.main(verbosity=2)
