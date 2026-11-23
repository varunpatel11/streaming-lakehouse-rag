"""Standalone benchmark script generating reproducible JSON + Markdown metrics."""

from __future__ import annotations

import json
from pathlib import Path

from streaming_lakehouse_rag.cli import cmd_benchmark

if __name__ == "__main__":
    out_path = Path("benchmarks/latest_report.json")
    result = cmd_benchmark(events_count=1000, updates=100, report_out=out_path)
    print(json.dumps(result, indent=2))
