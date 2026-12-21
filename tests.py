#!/usr/bin/env python3
"""Run the test suite; accepts the same arguments as pytest."""
import sys

import pytest

raise SystemExit(pytest.main(sys.argv[1:]))
