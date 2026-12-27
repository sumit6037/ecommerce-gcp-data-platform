"""Capture genuine test output, without presenting it as cloud evidence."""
import json
import os
import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
result = subprocess.run([sys.executable, "-m", "unittest", "discover", "-s", "tests", "-v"],
                        cwd=ROOT, text=True, capture_output=True)
report = {"kind": "local-unittest", "recorded_at": datetime.now(timezone.utc).isoformat(),
          "python": sys.version, "exit_code": result.returncode, "cloud_scenarios_executed": False,
          "stdout": result.stdout, "stderr": result.stderr}
(ROOT / "evidence/local-tests.json").write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
print(result.stderr)
sys.exit(result.returncode)
