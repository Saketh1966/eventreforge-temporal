"""SQLite transactional ledger with idempotency guarantees, invariant checks, and hash-chained audit logs."""

from __future__ import annotations

import hashlib
import json
import re
import sqlite3
import uuid
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from eventreforge.models import AuditEventRecord, ConsistencyCheck, TransactionStatus

REDACT_PATTERNS = [
    re.compile(r"sk-[A-Za-z0-9]{12,}"),
    re.compile(r"gh[opsu]_[A-Za-z0-9]{12,}"),
    re.compile(r"(?i)(bearer\s+)[A-Za-z0-9\-_\.]{12,}"),
    re.compile(r"(?i)(api_key|password|secret|card_number)\s*[:=]\s*['\"]?[^'\"\s,}]{4,}['\"]?"),
]

DEFAULT_INVENTORY: dict[str, int] = {
    "GPU-NODE-A100": 1000,
    "EDGE-SENSOR-KIT": 2500,
    "CLOUD-LIC-PRO": 5000,
}


def redact_text(text: str) -> str:
    out = text
    for pat in REDACT_PATTERNS:
        out = pat.sub("[REDACTED]", out)
    return out


class TransactionLedger:
    """ACID SQLite ledger backing Temporal activities with strict idempotency keys."""

    def __init__(self, db_path: Path | str) -> None:
        self.db_path = Path(db_path)
        self._is_memory = str(db_path) == ":memory:"
        self._mem_conn: sqlite3.Connection | None = None
        if not self._is_memory:
            self.db_path.parent.mkdir(parents=True, exist_ok=True)
        else:
            self._mem_conn = sqlite3.connect(":memory:", check_same_thread=False)
            self._mem_conn.row_factory = sqlite3.Row
        self._init_schema()

    def _connect(self) -> sqlite3.Connection:
        if self._is_memory and self._mem_conn is not None:
            return self._mem_conn
        conn = sqlite3.connect(str(self.db_path), timeout=15.0, check_same_thread=False)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode=WAL;")
        return conn

    def _init_schema(self) -> None:
        with self._connect() as conn:
            conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS inventory (
                    sku TEXT PRIMARY KEY,
                    initial_stock INTEGER NOT NULL,
                    available_stock INTEGER NOT NULL,
                    reserved_stock INTEGER NOT NULL
                );
                CREATE TABLE IF NOT EXISTS reservations (
                    order_id TEXT PRIMARY KEY,
                    sku TEXT NOT NULL,
                    quantity INTEGER NOT NULL,
                    status TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS payments (
                    order_id TEXT PRIMARY KEY,
                    auth_id TEXT NOT NULL,
                    amount_usd REAL NOT NULL,
                    status TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS shipments (
                    order_id TEXT PRIMARY KEY,
                    shipment_id TEXT NOT NULL,
                    status TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS orders (
                    order_id TEXT PRIMARY KEY,
                    workflow_id TEXT NOT NULL,
                    customer_id TEXT NOT NULL,
                    sku TEXT NOT NULL,
                    quantity INTEGER NOT NULL,
                    amount_usd REAL NOT NULL,
                    status TEXT NOT NULL,
                    updated_at TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS idempotency_keys (
                    idem_key TEXT PRIMARY KEY,
                    response_json TEXT NOT NULL,
                    created_at TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS audit_events (
                    seq INTEGER PRIMARY KEY AUTOINCREMENT,
                    timestamp TEXT NOT NULL,
                    actor TEXT NOT NULL,
                    action TEXT NOT NULL,
                    resource_id TEXT NOT NULL,
                    status TEXT NOT NULL,
                    details_json TEXT NOT NULL,
                    prev_hash TEXT NOT NULL,
                    record_hash TEXT NOT NULL
                );
                """
            )
            for sku, qty in DEFAULT_INVENTORY.items():
                conn.execute(
                    """
                    INSERT OR IGNORE INTO inventory (sku, initial_stock, available_stock, reserved_stock)
                    VALUES (?, ?, ?, 0)
                    """,
                    (sku, qty, qty),
                )

    def _get_idem(self, conn: sqlite3.Connection, idem_key: str) -> dict[str, Any] | None:
        row = conn.execute(
            "SELECT response_json FROM idempotency_keys WHERE idem_key = ?", (idem_key,)
        ).fetchone()
        return json.loads(row["response_json"]) if row else None

    def _save_idem(self, conn: sqlite3.Connection, idem_key: str, resp: dict[str, Any]) -> None:
        conn.execute(
            "INSERT OR IGNORE INTO idempotency_keys (idem_key, response_json, created_at) VALUES (?, ?, ?)",
            (idem_key, json.dumps(resp), datetime.now(UTC).isoformat()),
        )

    def upsert_order(
        self,
        order_id: str,
        workflow_id: str,
        customer_id: str,
        sku: str,
        quantity: int,
        amount_usd: float,
        status: TransactionStatus,
    ) -> None:
        now = datetime.now(UTC).isoformat()
        with self._connect() as conn:
            conn.execute(
                """
                INSERT INTO orders (order_id, workflow_id, customer_id, sku, quantity, amount_usd, status, updated_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(order_id) DO UPDATE SET
                    status=excluded.status,
                    workflow_id=excluded.workflow_id,
                    updated_at=excluded.updated_at
                """,
                (order_id, workflow_id, customer_id, sku, quantity, amount_usd, status.value, now),
            )

    def update_order_status(self, order_id: str, status: TransactionStatus) -> None:
        with self._connect() as conn:
            conn.execute(
                "UPDATE orders SET status = ?, updated_at = ? WHERE order_id = ?",
                (status.value, datetime.now(UTC).isoformat(), order_id),
            )

    def get_order(self, order_id: str) -> dict[str, Any] | None:
        with self._connect() as conn:
            row = conn.execute("SELECT * FROM orders WHERE order_id = ?", (order_id,)).fetchone()
        return dict(row) if row else None

    def list_orders(self, limit: int = 100) -> list[dict[str, Any]]:
        with self._connect() as conn:
            rows = conn.execute(
                "SELECT * FROM orders ORDER BY updated_at DESC LIMIT ?", (limit,)
            ).fetchall()
        return [dict(r) for r in rows]

    def reserve_inventory(self, order_id: str, sku: str, quantity: int, use_idempotency: bool = True) -> dict[str, Any]:
        idem_key = f"{order_id}:reserve_inventory"
        with self._connect() as conn:
            if use_idempotency:
                cached = self._get_idem(conn, idem_key)
                if cached is not None:
                    return cached | {"dedup_hit": True}

            inv = conn.execute("SELECT * FROM inventory WHERE sku = ?", (sku,)).fetchone()
            if not inv:
                raise ValueError(f"Unknown SKU: {sku}")
            if inv["available_stock"] < quantity:
                raise ValueError(f"Insufficient inventory for {sku}: need {quantity}, have {inv['available_stock']}")

            conn.execute(
                "UPDATE inventory SET available_stock = available_stock - ?, reserved_stock = reserved_stock + ? WHERE sku = ?",
                (quantity, quantity, sku),
            )
            conn.execute(
                """
                INSERT INTO reservations (order_id, sku, quantity, status) VALUES (?, ?, ?, 'RESERVED')
                ON CONFLICT(order_id) DO UPDATE SET quantity=reservations.quantity + excluded.quantity, status='RESERVED'
                """,
                (order_id, sku, quantity),
            )
            resp = {"order_id": order_id, "sku": sku, "quantity": quantity, "status": "RESERVED", "dedup_hit": False}
            if use_idempotency:
                self._save_idem(conn, idem_key, resp)
            return resp

    def release_inventory(self, order_id: str) -> dict[str, Any]:
        idem_key = f"{order_id}:release_inventory"
        with self._connect() as conn:
            cached = self._get_idem(conn, idem_key)
            if cached is not None:
                return cached | {"dedup_hit": True}

            res = conn.execute("SELECT * FROM reservations WHERE order_id = ?", (order_id,)).fetchone()
            if not res or res["status"] != "RESERVED":
                resp = {"order_id": order_id, "status": "NOOP", "dedup_hit": False}
                self._save_idem(conn, idem_key, resp)
                return resp

            conn.execute(
                "UPDATE inventory SET available_stock = available_stock + ?, reserved_stock = reserved_stock - ? WHERE sku = ?",
                (res["quantity"], res["quantity"], res["sku"]),
            )
            conn.execute("UPDATE reservations SET status = 'RELEASED' WHERE order_id = ?", (order_id,))
            resp = {"order_id": order_id, "sku": res["sku"], "quantity": res["quantity"], "status": "RELEASED", "dedup_hit": False}
            self._save_idem(conn, idem_key, resp)
            return resp

    def authorize_payment_sim(self, order_id: str, amount_usd: float, use_idempotency: bool = True) -> dict[str, Any]:
        idem_key = f"{order_id}:authorize_payment"
        with self._connect() as conn:
            if use_idempotency:
                cached = self._get_idem(conn, idem_key)
                if cached is not None:
                    return cached | {"dedup_hit": True}

            auth_id = f"sim_auth_{uuid.uuid5(uuid.NAMESPACE_DNS, order_id).hex[:10]}"
            conn.execute(
                """
                INSERT INTO payments (order_id, auth_id, amount_usd, status) VALUES (?, ?, ?, 'AUTHORIZED')
                ON CONFLICT(order_id) DO UPDATE SET status='AUTHORIZED'
                """,
                (order_id, auth_id, amount_usd),
            )
            resp = {"order_id": order_id, "auth_id": auth_id, "amount_usd": amount_usd, "status": "AUTHORIZED", "is_simulated": True, "dedup_hit": False}
            if use_idempotency:
                self._save_idem(conn, idem_key, resp)
            return resp

    def void_payment_sim(self, order_id: str) -> dict[str, Any]:
        idem_key = f"{order_id}:void_payment"
        with self._connect() as conn:
            cached = self._get_idem(conn, idem_key)
            if cached is not None:
                return cached | {"dedup_hit": True}
            row = conn.execute("SELECT * FROM payments WHERE order_id = ?", (order_id,)).fetchone()
            if not row or row["status"] == "VOIDED":
                resp = {"order_id": order_id, "status": "NOOP", "dedup_hit": False}
                self._save_idem(conn, idem_key, resp)
                return resp
            conn.execute("UPDATE payments SET status = 'VOIDED' WHERE order_id = ?", (order_id,))
            resp = {"order_id": order_id, "auth_id": row["auth_id"], "status": "VOIDED", "is_simulated": True, "dedup_hit": False}
            self._save_idem(conn, idem_key, resp)
            return resp

    def capture_payment_sim(self, order_id: str) -> dict[str, Any]:
        idem_key = f"{order_id}:capture_payment"
        with self._connect() as conn:
            cached = self._get_idem(conn, idem_key)
            if cached is not None:
                return cached | {"dedup_hit": True}
            conn.execute("UPDATE payments SET status = 'CAPTURED' WHERE order_id = ?", (order_id,))
            resp = {"order_id": order_id, "status": "CAPTURED", "is_simulated": True, "dedup_hit": False}
            self._save_idem(conn, idem_key, resp)
            return resp

    def allocate_shipment(self, order_id: str, use_idempotency: bool = True) -> dict[str, Any]:
        idem_key = f"{order_id}:allocate_shipment"
        with self._connect() as conn:
            if use_idempotency:
                cached = self._get_idem(conn, idem_key)
                if cached is not None:
                    return cached | {"dedup_hit": True}
            ship_id = f"ship_{uuid.uuid5(uuid.NAMESPACE_DNS, f'ship.{order_id}').hex[:10]}"
            conn.execute(
                """
                INSERT INTO shipments (order_id, shipment_id, status) VALUES (?, ?, 'ALLOCATED')
                ON CONFLICT(order_id) DO UPDATE SET status='ALLOCATED'
                """,
                (order_id, ship_id),
            )
            resp = {"order_id": order_id, "shipment_id": ship_id, "status": "ALLOCATED", "dedup_hit": False}
            if use_idempotency:
                self._save_idem(conn, idem_key, resp)
            return resp

    def cancel_shipment(self, order_id: str) -> dict[str, Any]:
        idem_key = f"{order_id}:cancel_shipment"
        with self._connect() as conn:
            cached = self._get_idem(conn, idem_key)
            if cached is not None:
                return cached | {"dedup_hit": True}
            row = conn.execute("SELECT * FROM shipments WHERE order_id = ?", (order_id,)).fetchone()
            if not row or row["status"] == "CANCELLED":
                resp = {"order_id": order_id, "status": "NOOP", "dedup_hit": False}
                self._save_idem(conn, idem_key, resp)
                return resp
            conn.execute("UPDATE shipments SET status = 'CANCELLED' WHERE order_id = ?", (order_id,))
            resp = {"order_id": order_id, "shipment_id": row["shipment_id"], "status": "CANCELLED", "dedup_hit": False}
            self._save_idem(conn, idem_key, resp)
            return resp

    def finalize_order_settlement(self, order_id: str) -> None:
        """Mark reservation as fulfilled and shipment as dispatched."""
        with self._connect() as conn:
            conn.execute("UPDATE reservations SET status = 'FULFILLED' WHERE order_id = ?", (order_id,))
            conn.execute("UPDATE shipments SET status = 'DISPATCHED' WHERE order_id = ?", (order_id,))

    def check_consistency(self) -> ConsistencyCheck:
        anomalies: list[str] = []
        with self._connect() as conn:
            inv_rows = [dict(r) for r in conn.execute("SELECT * FROM inventory").fetchall()]
            for inv in inv_rows:
                # Sum active RESERVED or FULFILLED quantities for this SKU
                res_row = conn.execute(
                    "SELECT COALESCE(SUM(quantity), 0) AS qty FROM reservations WHERE sku = ? AND status IN ('RESERVED', 'FULFILLED')",
                    (inv["sku"],),
                ).fetchone()
                expected_used = int(res_row["qty"])
                actual_used = inv["initial_stock"] - inv["available_stock"]
                if actual_used != expected_used or inv["available_stock"] < 0:
                    anomalies.append(
                        f"Inventory mismatch for {inv['sku']}: initial={inv['initial_stock']}, available={inv['available_stock']}, expected_used={expected_used}"
                    )

            # Check for duplicate over-allocation (reservation quantity != ordered quantity)
            dup_res = conn.execute(
                """
                SELECT o.order_id, o.quantity AS ordered_qty, r.quantity AS reserved_qty
                FROM orders o JOIN reservations r ON o.order_id = r.order_id
                WHERE r.quantity != o.quantity
                """
            ).fetchall()
            for dr in dup_res:
                anomalies.append(
                    f"Duplicate over-allocation on {dr['order_id']}: ordered={dr['ordered_qty']}, reserved={dr['reserved_qty']}"
                )

            # Check for uncompensated payments on COMPENSATED/FAILED orders
            bad_pay = conn.execute(
                """
                SELECT o.order_id, o.status AS o_status, p.status AS p_status
                FROM orders o JOIN payments p ON o.order_id = p.order_id
                WHERE o.status IN ('COMPENSATED', 'FAILED') AND p.status != 'VOIDED'
                """
            ).fetchall()
            for bp in bad_pay:
                anomalies.append(f"Order {bp['order_id']} is {bp['o_status']} but payment is {bp['p_status']}")

            bad_ship = conn.execute(
                """
                SELECT o.order_id, o.status AS o_status, s.status AS s_status
                FROM orders o JOIN shipments s ON o.order_id = s.order_id
                WHERE o.status IN ('COMPENSATED', 'FAILED') AND s.status != 'CANCELLED'
                """
            ).fetchall()
            for bs in bad_ship:
                anomalies.append(f"Order {bs['order_id']} is {bs['o_status']} but shipment is {bs['s_status']}")

        audit_res = self.verify_audit_chain()
        if not audit_res["valid"]:
            anomalies.append(f"Audit hash chain broken at seq={audit_res['broken_seq']}")

        return ConsistencyCheck(
            consistent=len(anomalies) == 0,
            inventory_invariant_ok=not any("Inventory" in a for a in anomalies),
            payment_invariant_ok=not any("payment" in a for a in anomalies),
            shipment_invariant_ok=not any("shipment" in a for a in anomalies),
            audit_chain_ok=bool(audit_res["valid"]),
            sku_balances=inv_rows,
            anomalies=anomalies,
        )

    def append_audit(
        self,
        actor: str,
        action: str,
        resource_id: str,
        status: str,
        details: dict[str, Any] | None = None,
    ) -> AuditEventRecord:
        ts = datetime.now(UTC).isoformat()
        clean_details = redact_text(json.dumps(details or {}, sort_keys=True))
        with self._connect() as conn:
            last = conn.execute("SELECT record_hash FROM audit_events ORDER BY seq DESC LIMIT 1").fetchone()
            prev_hash = last["record_hash"] if last else ("0" * 64)
            canonical = f"{ts}|{actor}|{action}|{resource_id}|{status}|{clean_details}|{prev_hash}"
            rec_hash = hashlib.sha256(canonical.encode("utf-8")).hexdigest()
            cur = conn.execute(
                """
                INSERT INTO audit_events (timestamp, actor, action, resource_id, status, details_json, prev_hash, record_hash)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (ts, actor, action, resource_id, status, clean_details, prev_hash, rec_hash),
            )
            seq = int(cur.lastrowid)
        return AuditEventRecord(
            seq=seq,
            timestamp=ts,
            actor=actor,
            action=action,
            resource_id=resource_id,
            status=status,
            details_json=clean_details,
            prev_hash=prev_hash,
            record_hash=rec_hash,
        )

    def list_audit_events(self, limit: int = 100) -> list[AuditEventRecord]:
        with self._connect() as conn:
            rows = conn.execute("SELECT * FROM audit_events ORDER BY seq DESC LIMIT ?", (limit,)).fetchall()
        return [AuditEventRecord(**dict(r)) for r in rows]

    def verify_audit_chain(self) -> dict[str, Any]:
        with self._connect() as conn:
            rows = conn.execute("SELECT * FROM audit_events ORDER BY seq ASC").fetchall()
        expected_prev = "0" * 64
        for row in rows:
            if row["prev_hash"] != expected_prev:
                return {"valid": False, "checked_records": len(rows), "broken_seq": row["seq"]}
            canonical = (
                f"{row['timestamp']}|{row['actor']}|{row['action']}|"
                f"{row['resource_id']}|{row['status']}|{row['details_json']}|{row['prev_hash']}"
            )
            recomputed = hashlib.sha256(canonical.encode("utf-8")).hexdigest()
            if recomputed != row["record_hash"]:
                return {"valid": False, "checked_records": len(rows), "broken_seq": row["seq"]}
            expected_prev = row["record_hash"]
        return {"valid": True, "checked_records": len(rows), "broken_seq": None}
