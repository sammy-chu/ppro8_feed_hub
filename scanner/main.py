"""CLI entry point for the Tick Momentum Scanner."""

from __future__ import annotations

if __package__ in (None, ""):
    import pathlib
    import sys

    sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent.parent))
    from scanner.config import load_config
    from scanner.engine import TickMomentumScanner
else:
    from .config import load_config
    from .engine import TickMomentumScanner


def main() -> None:
    config = load_config()
    scanner = TickMomentumScanner(config)
    scanner.run()


if __name__ == "__main__":
    main()
