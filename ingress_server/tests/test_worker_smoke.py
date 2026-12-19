import json
import logging
from pathlib import Path

import bukov_fixtures as bukov

from ingress_server.app_config import AppConfig, load_app_config
from ingress_server.queue_storage import QueueStorage
from ingress_server.worker import _process_one
from ingress_server.worker import _process_available_files

LOG = logging.getLogger(__name__)


def prepare_test_environment() -> AppConfig:
    script_dir = Path(__file__).parent
    config_path = script_dir / "inputs" / "endpoints_config.yaml"

    return load_app_config(config_path)


def test_worker_process_one_with_json_payload() -> None:
    test_dir = Path(__file__).parent
    app_config = prepare_test_environment()

    data_path = test_dir / "data" / "20251124T011503_3b200e72354d.json"
    LOG.info("Testing _process_one with data path: %s", data_path)

    _process_one(app_config, data_path)


def test_extractor_from_inputs_dir():
    app_config = prepare_test_environment()

    _process_available_files(app_config)


def test_payload_without_values_is_not_failed(tmp_path, monkeypatch):
    """A payload with the sensor list but no readings leaves the queue as success."""
    storage = QueueStorage(str(tmp_path / "queue"))
    storage.ensure_layout()
    payload = json.loads((bukov.DATA_DIR / bukov.OLDEST).read_text(encoding="utf-8"))
    for site in payload["data"]:
        for sensor in site["data"]:
            sensor["data"] = []
    meta = json.loads((bukov.DATA_DIR / (bukov.OLDEST + ".meta.json")).read_text(encoding="utf-8"))
    meta["schema_path"] = bukov.SCHEMA
    storage.put_item(
        name=f"{bukov.ENDPOINT}_{bukov.OLDEST}",
        payload=json.dumps(payload).encode("utf-8"),
        meta=json.dumps(meta).encode("utf-8"),
    )
    monkeypatch.setenv("ZF_STORE_URL", str(tmp_path / "bukov_store.zarr"))

    assert _process_available_files(bukov.app_config(storage))

    assert storage.list_accepted() == []
    assert storage._item_names("failed") == []
