"""Print raw CSV records with their partition and offset."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from lab_common import consume


if __name__ == "__main__":
    consume()
