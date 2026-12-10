"""API and CLI integration tests for EventReforge."""

from pathlib import Path

from fastapi.testclient import TestClient
from typer.testing import CliRunner

from eventreforge.api.app import create_app
from eventreforge.cli import app as cli_app
from eventreforge.config import Settings

runner = CliRunner()


def test_api_endpoints_and_chaos_comparison(tmp_path: Path) -> None:
    app = create_app(Settings(db_path=tmp_path / "api.db", require_api_key=False))
    client = TestClient(app)

    assert client.get("/health").json()["status"] == "ok"

    # Execute Chaos Comparison: fatal failure + duplicate flood
    res = client.post(
        "/chaos/compare",
        json={
            "order_id": "ORD-API-1",
            "customer_id": "CUST-API",
            "sku": "GPU-NODE-A100",
            "quantity": 3,
            "amount_usd": 900.0,
            "faults": {
                "fatal_fail_at_step": "allocate_shipment",
                "duplicate_submit_count": 2,
            },
        },
    )
    assert res.status_code == 200
    body = res.json()
    assert body["naive_baseline"]["consistent"] is False
    assert len(body["naive_baseline"]["anomalies"]) > 0
    assert body["eventreforge_temporal"]["consistent"] is True
    assert body["eventreforge_temporal"]["outcome"]["status"] == "COMPENSATED"
    assert client.get("/ledger/consistency").json()["consistent"] is True


def test_cli_run_saga_and_verify_audit(tmp_path: Path) -> None:
    db = tmp_path / "cli.db"
    r1 = runner.invoke(
        cli_app,
        ["run-saga", "--order-id", "ORD-CLI-9", "--transient-auth-failures", "1", "--db-path", str(db)],
    )
    assert r1.exit_code == 0

    r2 = runner.invoke(cli_app, ["verify-audit", "--db-path", str(db)])
    assert r2.exit_code == 0
