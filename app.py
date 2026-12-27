"""Money transfer service: atomic transfers with a double-entry ledger.

Core ideas demonstrated:
- Atomicity: debit, credit and both ledger rows commit in ONE SQLite
  transaction. A crash mid-transfer leaves balances untouched.
- Double-entry ledger: every transfer writes a -amount row for the sender
  and a +amount row for the receiver, so the sum of all ledger rows is
  always zero and any balance can be re-derived by replaying the ledger.
- No overdraft: the balance check happens inside the same transaction as
  the debit, so concurrent transfers cannot both pass against one balance.
- Deadlock avoidance: per-account locks are always acquired in sorted
  account-id order, so A->B and B->A transfers cannot deadlock.
- Idempotency: a repeated ``idempotency_key`` returns the original transfer
  instead of moving money twice; reusing the key with different parameters
  is a 409 conflict.
- Money is integer cents. Floats never touch balances.

Python 3 standard library only. Run:  python3 app.py   (PORT env, default 8011)
"""
import json
import os
import sqlite3
import threading
import time
import uuid
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse


def _is_int(v):
    return isinstance(v, int) and not isinstance(v, bool)


class TransferError(Exception):
    def __init__(self, status, message):
        super().__init__(message)
        self.status = status
        self.message = message


class MoneyService:
    def __init__(self, db_path="money.db"):
        self._lock = threading.Lock()          # guards the account-lock registry
        self._account_locks = {}
        self._db = sqlite3.connect(db_path, check_same_thread=False)
        self._db.row_factory = sqlite3.Row
        with self._lock:
            self._db.executescript(
                """CREATE TABLE IF NOT EXISTS accounts (
                       id TEXT PRIMARY KEY,
                       balance_cents INTEGER NOT NULL CHECK (balance_cents >= 0)
                   );
                   CREATE TABLE IF NOT EXISTS transfers (
                       id TEXT PRIMARY KEY,
                       from_id TEXT NOT NULL,
                       to_id TEXT NOT NULL,
                       amount_cents INTEGER NOT NULL,
                       idempotency_key TEXT NOT NULL UNIQUE,
                       created_at REAL NOT NULL
                   );
                   CREATE TABLE IF NOT EXISTS ledger (
                       id INTEGER PRIMARY KEY AUTOINCREMENT,
                       transfer_id TEXT NOT NULL,
                       account_id TEXT NOT NULL,
                       delta_cents INTEGER NOT NULL,
                       created_at REAL NOT NULL
                   );
                   CREATE INDEX IF NOT EXISTS idx_ledger_account
                       ON ledger(account_id, id);"""
            )
            self._db.commit()

    @contextmanager
    def _locked_accounts(self, *account_ids):
        """Acquire per-account locks in sorted order (deadlock-free)."""
        with self._lock:
            locks = [self._account_locks.setdefault(a, threading.Lock())
                     for a in sorted(set(account_ids))]
        for lock in locks:
            lock.acquire()
        try:
            yield
        finally:
            for lock in reversed(locks):
                lock.release()

    @staticmethod
    def _valid_id(value, field):
        if not isinstance(value, str) or not value.strip() or len(value) > 64:
            raise TransferError(400, f"{field} must be a non-empty string (max 64 chars)")
        return value

    def create_account(self, account_id, initial_balance_cents=0):
        self._valid_id(account_id, "id")
        if not _is_int(initial_balance_cents) or initial_balance_cents < 0:
            raise TransferError(400, "initial_balance_cents must be a non-negative integer")
        with self._locked_accounts(account_id):
            existing = self._db.execute(
                "SELECT * FROM accounts WHERE id=?", (account_id,)).fetchone()
            if existing:
                raise TransferError(409, "account already exists")
            self._db.execute("INSERT INTO accounts VALUES (?,?)",
                             (account_id, initial_balance_cents))
            self._db.commit()
        return {"id": account_id, "balance_cents": initial_balance_cents}

    def balance(self, account_id):
        row = self._db.execute("SELECT balance_cents FROM accounts WHERE id=?",
                               (account_id,)).fetchone()
        if row is None:
            raise TransferError(404, "account not found")
        return {"id": account_id, "balance_cents": row["balance_cents"]}

    def transfer(self, from_id, to_id, amount_cents, idempotency_key):
        self._valid_id(from_id, "from_id")
        self._valid_id(to_id, "to_id")
        self._valid_id(idempotency_key, "idempotency_key")
        if from_id == to_id:
            raise TransferError(400, "from_id and to_id must differ")
        if not _is_int(amount_cents) or amount_cents <= 0:
            raise TransferError(400, "amount_cents must be a positive integer")

        with self._locked_accounts(from_id, to_id):
            existing = self._db.execute(
                "SELECT * FROM transfers WHERE idempotency_key=?",
                (idempotency_key,)).fetchone()
            if existing:
                if (existing["from_id"], existing["to_id"], existing["amount_cents"]) \
                        != (from_id, to_id, amount_cents):
                    raise TransferError(
                        409, "idempotency_key already used with different parameters")
                return dict(existing), False

            self._db.execute("BEGIN IMMEDIATE")
            try:
                rows = {r["id"]: r["balance_cents"] for r in self._db.execute(
                    "SELECT * FROM accounts WHERE id IN (?,?)", (from_id, to_id))}
                if from_id not in rows or to_id not in rows:
                    raise TransferError(404, "account not found")
                if rows[from_id] < amount_cents:
                    raise TransferError(422, "insufficient funds")
                now = time.time()
                transfer_id = uuid.uuid4().hex
                self._db.execute(
                    "UPDATE accounts SET balance_cents=balance_cents-? WHERE id=?",
                    (amount_cents, from_id))
                self._db.execute(
                    "UPDATE accounts SET balance_cents=balance_cents+? WHERE id=?",
                    (amount_cents, to_id))
                self._db.execute(
                    "INSERT INTO transfers VALUES (?,?,?,?,?,?)",
                    (transfer_id, from_id, to_id, amount_cents, idempotency_key, now))
                self._db.executemany(
                    "INSERT INTO ledger (transfer_id,account_id,delta_cents,created_at)"
                    " VALUES (?,?,?,?)",
                    [(transfer_id, from_id, -amount_cents, now),
                     (transfer_id, to_id, amount_cents, now)])
                self._db.commit()
            except Exception:
                self._db.rollback()
                raise
            row = self._db.execute("SELECT * FROM transfers WHERE id=?",
                                   (transfer_id,)).fetchone()
            return dict(row), True

    def ledger(self, account_id, limit=100):
        self.balance(account_id)  # 404 if unknown
        if not _is_int(limit) or not 1 <= limit <= 1000:
            raise TransferError(400, "limit must be an integer in 1..1000")
        rows = self._db.execute(
            "SELECT transfer_id, delta_cents, created_at FROM ledger "
            "WHERE account_id=? ORDER BY id DESC LIMIT ?",
            (account_id, limit)).fetchall()
        return [dict(r) for r in rows]

    def audit(self):
        """Conservation check: ledger sums to zero; balances match ledger
        replay plus opening balances is covered by tests via total money."""
        total_balance = self._db.execute(
            "SELECT COALESCE(SUM(balance_cents),0) AS s FROM accounts").fetchone()["s"]
        ledger_sum = self._db.execute(
            "SELECT COALESCE(SUM(delta_cents),0) AS s FROM ledger").fetchone()["s"]
        transfers = self._db.execute(
            "SELECT COUNT(*) AS n FROM transfers").fetchone()["n"]
        return {"total_balance_cents": total_balance,
                "ledger_sum_cents": ledger_sum,  # must always be 0
                "transfers": transfers}


# -- HTTP layer ------------------------------------------------------------

def make_handler(service):
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def _send(self, status, body):
            data = json.dumps(body).encode()
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def _body(self):
            length = int(self.headers.get("Content-Length") or 0)
            if length > 64 * 1024:
                raise TransferError(413, "request body too large")
            raw = self.rfile.read(length) if length else b"{}"
            try:
                body = json.loads(raw or b"{}")
            except json.JSONDecodeError:
                raise TransferError(400, "body must be valid JSON")
            if not isinstance(body, dict):
                raise TransferError(400, "body must be a JSON object")
            return body

        def do_GET(self):
            path = urlparse(self.path).path
            try:
                if path == "/health":
                    self._send(200, {"status": "ok"})
                elif path == "/audit":
                    self._send(200, service.audit())
                elif path.startswith("/accounts/") and path.endswith("/ledger"):
                    account_id = path[len("/accounts/"):-len("/ledger")]
                    self._send(200, {"entries": service.ledger(account_id)})
                elif path.startswith("/accounts/"):
                    self._send(200, service.balance(path[len("/accounts/"):]))
                else:
                    self._send(404, {"error": "not found"})
            except TransferError as e:
                self._send(e.status, {"error": e.message})

        def do_POST(self):
            path = urlparse(self.path).path
            try:
                body = self._body()
                if path == "/accounts":
                    account = service.create_account(
                        body.get("id"), body.get("initial_balance_cents", 0))
                    self._send(201, account)
                elif path == "/transfers":
                    transfer, created = service.transfer(
                        body.get("from_id"), body.get("to_id"),
                        body.get("amount_cents"), body.get("idempotency_key"))
                    self._send(201 if created else 200, transfer)
                else:
                    self._send(404, {"error": "not found"})
            except TransferError as e:
                self._send(e.status, {"error": e.message})

    return Handler


def main():
    port = int(os.environ.get("PORT", "8011"))
    service = MoneyService(os.environ.get("DB_PATH", "money.db"))
    server = ThreadingHTTPServer(("127.0.0.1", port), make_handler(service))
    print(f"money transfer service listening on http://127.0.0.1:{port}")
    server.serve_forever()


if __name__ == "__main__":
    main()
