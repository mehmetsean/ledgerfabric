import argparse
import sys
from pathlib import Path

from ledgerfabric.monitor import MonitorError, load_runs, report_lines
from ledgerfabric.report import DISCLAIMER


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(description="Summarize local run records")
    parser.add_argument("records", type=Path)
    args = parser.parse_args(argv)
    try:
        runs = load_runs(args.records)
    except MonitorError as error:
        print(f"error: {error}", file=sys.stderr)
        return 2
    for line in report_lines(runs):
        print(line)
    print(DISCLAIMER)
    return 1 if any(r.status == "Failed" for _, rs in runs for r in rs) else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
