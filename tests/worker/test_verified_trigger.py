"""Regression tests: the validation worker must never request a full refresh."""

import base64
import importlib.util
import json
import sys
from datetime import datetime
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest
from pydantic import ValidationError

# worker.py uses top-level imports (`from handler import ...`) that resolve only
# when the worker directory itself is on sys.path, as it is in the container.
WORKER_DIR = Path(__file__).resolve().parents[2] / "worker"
sys.path.insert(0, str(WORKER_DIR))

_spec = importlib.util.spec_from_file_location("validation_worker", WORKER_DIR / "worker.py")
worker_module = importlib.util.module_from_spec(_spec)
# Do not install the worker's OTLP provider during tests (it would try to
# export spans to an unconfigured collector).
with patch("opentelemetry.trace.set_tracer_provider"):
    _spec.loader.exec_module(worker_module)


def _payload_smd():
    return worker_module.PayloadSMD(
        file_name="rni.xlsx",
        balai="balai",
        year=2025,
        semester=1,
        routes=["01001"],
    )


def test_trigger_message_rejects_full_refresh_true():
    with pytest.raises(ValidationError):
        worker_module.TriggerMessage(
            job_id="job-1",
            routing_key="verified.rni",
            year=2025,
            semester=1,
            routes=["01001"],
            full_refresh=True,
            emitted_at=datetime.now(),
        )


def test_publish_verified_trigger_sends_full_refresh_false():
    worker = worker_module.ValidationWorker()
    worker._rmq_channel = MagicMock()

    worker.publish_verified_trigger("job-1", "RNI", _payload_smd())

    call = worker._rmq_channel.basic_publish.call_args
    assert call.kwargs["exchange"] == "validation.events"
    assert call.kwargs["routing_key"] == "verified.rni"
    assert json.loads(call.kwargs["body"])["full_refresh"] is False


def test_validate_false_job_publishes_non_destructive_trigger(monkeypatch):
    """A force-written (validate=False) job used to emit full_refresh=true."""
    worker = worker_module.ValidationWorker()
    worker._rmq_channel = MagicMock()

    verified_event = json.dumps(
        {
            "type": "succeeded",
            "payload": {"job_id": "job-1", "result": {"status": "verified"}},
        }
    )
    monkeypatch.setattr(worker_module, "WRITE_VERIFIED_DATA", 1)
    monkeypatch.setattr(worker, "smd_validate", lambda *args: verified_event)

    details = {
        "file_name": "rni.xlsx",
        "balai": "balai",
        "year": 2025,
        "semester": 1,
        "routes": ["01001"],
    }
    job = {
        "job_id": "job-1",
        "data_type": "RNI",
        "validate": False,
        "details": base64.b64encode(json.dumps(details).encode()).decode(),
    }

    worker.handle_job(
        MagicMock(),
        MagicMock(delivery_tag=1),
        MagicMock(headers={}),
        json.dumps(job).encode(),
    )

    trigger_calls = [
        call
        for call in worker._rmq_channel.basic_publish.call_args_list
        if call.kwargs.get("exchange") == "validation.events"
    ]
    assert len(trigger_calls) == 1
    assert json.loads(trigger_calls[0].kwargs["body"])["full_refresh"] is False
