import os
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
_tmp = tempfile.mkdtemp(prefix="recon_test_")
os.environ["WEBHOOK_SECRET"] = "test-secret"
os.environ["DB_PATH"] = os.path.join(_tmp, "recon.db")
os.environ["OUTPUT_DIR"] = os.path.join(_tmp, "out")
os.environ["DATA_DIR"] = str(ROOT / "data")
os.environ.pop("ADMIN_TOKEN", None)
