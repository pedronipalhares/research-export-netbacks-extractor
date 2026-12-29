"""Scheduled research indicators from one pinned source workspace."""
from __future__ import annotations

import json
import os
from pathlib import Path

from runtime_config import datasets_dir
from utils.indicators import run_indicators


def main():
    family = os.environ["DATA_EXTRATOS_INDICATOR_FAMILY"]
    context = {"generation_id": __import__("uuid").uuid4().hex}
    result = run_indicators(datasets_dir(), datasets_dir(), context["generation_id"], selected_families=[family], context=context)
    status = result["families"][family]
    if status["status"] != "available":
        raise RuntimeError(f"{family}: {status['reason']}")
    print(json.dumps({"family": family, "status": "available", "rows": status["row_count"], "lineage_id": status["lineage_id"]}))


if __name__ == "__main__":
    main()
