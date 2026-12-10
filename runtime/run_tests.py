"""Run regressions with no external API traffic and save a compact result."""

from datetime import datetime, timezone
import importlib.metadata
import json
from pathlib import Path
import platform
import unittest


ROOT = Path(__file__).resolve().parent


def main():
    suite = unittest.defaultTestLoader.discover(str(ROOT / "tests"))
    def ids(node):
        for item in node:
            if isinstance(item, unittest.TestSuite):
                yield from ids(item)
            else:
                yield item.id()
    test_ids = list(ids(suite))
    result = unittest.TextTestRunner(verbosity=2).run(suite)
    output = {"checked_at_utc": datetime.now(timezone.utc).isoformat(), "network_used": "loopback HTTP fixtures only", "external_network_used": False,
              "python": platform.python_version(), "tests_run": result.testsRun, "test_ids": test_ids,
              "failures": [(str(t), message) for t, message in result.failures],
              "errors": [(str(t), message) for t, message in result.errors],
              "skipped": [(str(test), reason) for test, reason in result.skipped], "passed": result.wasSuccessful(),
              "dependencies": {name: importlib.metadata.version(name) for name in
                               (("requests", "beautifulsoup4", "pyarrow", "zstandard", "tzdata")
                                if platform.system() == "Windows" else ("requests", "beautifulsoup4", "pyarrow", "zstandard"))},
              "scope": "Synthetic transport/process-interruption fixtures; not an assertion that a whole real archive has been scanned"}
    target = ROOT / "test-results"
    target.mkdir(exist_ok=True)
    (target / "unit-tests.json").write_text(json.dumps(output, ensure_ascii=False, indent=2), encoding="utf-8")
    return 0 if result.wasSuccessful() else 1


if __name__ == "__main__":
    raise SystemExit(main())
