"""CLI entry point for the Scanner Engine."""

from __future__ import annotations

if __package__ in (None, ""):
    import pathlib
    import sys

    sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent.parent))
    from scanner.engine import ScannerEngine
    from scanner.scanners.breakout import BreakoutScanner
    from scanner.scanners.range import RangeScanner
else:
    from .engine import ScannerEngine
    from .scanners.breakout import BreakoutScanner
    from .scanners.range import RangeScanner


def main() -> None:
    engine = ScannerEngine()
    engine.register_scanner(BreakoutScanner())
    engine.register_scanner(RangeScanner())
    
    try:
        engine.run()
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
