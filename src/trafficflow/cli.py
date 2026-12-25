"""Entry-point helper for the src/0X_*.py scripts: console setup, logging, and
turning library exceptions into a clear message + exit code 1."""
import logging
import sys
from typing import Callable

from .config import ensure_dirs
from .errors import TrafficFlowError


def setup_console() -> None:
    """UTF-8 console output (accents, symbols) even on Windows / redirected output."""
    for stream in (sys.stdout, sys.stderr):
        try:
            stream.reconfigure(encoding="utf-8", errors="replace")
        except (AttributeError, ValueError):
            pass


def setup_logging(level: int = logging.INFO) -> None:
    """Message-only format: the scripts' console output stays as readable as before."""
    logging.basicConfig(level=level, format="%(message)s", stream=sys.stdout, force=True)
    for noisy in ("py4j", "matplotlib"):
        logging.getLogger(noisy).setLevel(logging.WARNING)


def run_cli(main: Callable[[], None]) -> None:
    setup_console()
    setup_logging()
    ensure_dirs()
    try:
        main()
    except TrafficFlowError as e:
        print(f"\n[ERREUR] {e}\n", file=sys.stderr)
        sys.exit(1)
