"""Unit and security tests for TransactionLedger idempotency, invariants, and audit chain."""

import sqlite3
from pathlib import Path

from fastapi.testclient import TestClient

from eventreforge.api.app import create_app
from eventreforge.config import Settings
from eventreforge.models import TransactionStatus
from eventreforge.storage.ledger import TransactionLedger


def test_idempotency_prevents_double_reservation_and_double_payment(tmp_path: Path) -> None:
    ledger = TransactionLedger(tmp_path / "idem.db")
    r1 = ledger.reserve_inventory("ORD-1", "GPU-NODE-A100", 5, use_idempotency=True)
    r2 = ledger.reserve_inventory("ORD-1", "GPU-NODE-A100", 5, use_idempotency=True)
    assert r1["dedup_hit"] is False
    assert r2["dedup_hit"] is True

    p1 = ledger.authorize_payment_sim("ORD-1", 1000.0, use_idempotency=True)
    p2 = ledger.authorize_payment_sim("ORD-1", 1000.0, use_idempotency=True)
    assert p1["auth_id"] == p2["auth_id"]
    assert p2["dedup_hit"] is True

    cons = ledger.check_consistency()
    assert cons.consistent is True
    gpu_bal = next(b for b in cons.sku_balances if b["sku"] == "GPU-NODE-A100")
    assert gpu_bal["available_stock"] == 995
    assert gpu_bal["reserved_stock"] == 5


def test_api_key_auth_redaction_and_audit_tamper_detection(tmp_path: Path) -> None:
    db_file = tmp_path / "sec.db"
    app = create_app(Settings(db_path=db_file, require_api_key=True, api_key="secret-er-key"))
    client = TestClient(app)

    assert client.post("/transactions/execute", json={"order_id": "O1", "customer_id": "C1", "amount_usd": 100}).status_code == 401

    ledger: TransactionLedger = app.state.ledger
    ledger.upsert_order("O1", "saga-O1", "C1", "GPU-NODE-A100", 1, 100.0, TransactionStatus.PENDING)
    headers = {"X-API-Key": "secret-er-key"}
    res = client.post(
        "/transactions/O1/signal/approve",
        json={"reviewer": "ops_mgr", "approved": True, "reason": "ok; token sk-1234567890abcdef1234"},
        headers=headers,
    )
    assert res.status_code == 200

    events = client.get("/audit/events").json()
    assert any("[REDACTED]" in e["details_json"] for e in events)
    assert all("sk-1234567890abcdef1234" not in e["details_json"] for e in events)
    assert client.get("/audit/verify").json()["valid"] is True

    with sqlite3.connect(db_file) as conn:
        conn.execute("UPDATE audit_events SET status = 'TAMPERED' WHERE seq = 1")
    assert client.get("/audit/verify").json()["valid"] is False
