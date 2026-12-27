import json
import threading
import unittest
import urllib.request
from http.server import ThreadingHTTPServer

from app import MoneyService, TransferError, make_handler


class MoneyServiceTest(unittest.TestCase):
    def setUp(self):
        self.s = MoneyService(":memory:")
        self.s.create_account("alice", 10000)
        self.s.create_account("bob", 500)

    def test_transfer_moves_money(self):
        transfer, created = self.s.transfer("alice", "bob", 2500, "k1")
        self.assertTrue(created)
        self.assertEqual(self.s.balance("alice")["balance_cents"], 7500)
        self.assertEqual(self.s.balance("bob")["balance_cents"], 3000)

    def test_insufficient_funds_changes_nothing(self):
        with self.assertRaises(TransferError) as ctx:
            self.s.transfer("bob", "alice", 501, "k1")
        self.assertEqual(ctx.exception.status, 422)
        self.assertEqual(self.s.balance("bob")["balance_cents"], 500)
        self.assertEqual(self.s.balance("alice")["balance_cents"], 10000)
        self.assertEqual(self.s.audit()["transfers"], 0)

    def test_idempotent_retry_moves_money_once(self):
        first, _ = self.s.transfer("alice", "bob", 1000, "pay-1")
        second, created = self.s.transfer("alice", "bob", 1000, "pay-1")
        self.assertFalse(created)
        self.assertEqual(first["id"], second["id"])
        self.assertEqual(self.s.balance("bob")["balance_cents"], 1500)

    def test_idempotency_key_reuse_with_different_params_conflicts(self):
        self.s.transfer("alice", "bob", 1000, "pay-1")
        with self.assertRaises(TransferError) as ctx:
            self.s.transfer("alice", "bob", 2000, "pay-1")
        self.assertEqual(ctx.exception.status, 409)

    def test_double_entry_ledger_sums_to_zero(self):
        self.s.transfer("alice", "bob", 3000, "k1")
        self.s.transfer("bob", "alice", 1000, "k2")
        audit = self.s.audit()
        self.assertEqual(audit["ledger_sum_cents"], 0)
        self.assertEqual(audit["total_balance_cents"], 10500)  # conserved
        alice_entries = self.s.ledger("alice")
        self.assertEqual(sum(e["delta_cents"] for e in alice_entries), -2000)

    def test_concurrent_opposite_transfers_no_deadlock_no_overdraft(self):
        # A->B and B->A at the same time: sorted lock order prevents deadlock.
        errors = []

        def move(src, dst, n):
            for i in range(50):
                try:
                    self.s.transfer(src, dst, 10, f"{src}-{n}-{i}")
                except TransferError as e:
                    errors.append(e)

        threads = [threading.Thread(target=move, args=("alice", "bob", n))
                   for n in range(4)] + \
                  [threading.Thread(target=move, args=("bob", "alice", n))
                   for n in range(4)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=10)
        self.assertFalse(any(t.is_alive() for t in threads), "deadlock suspected")
        audit = self.s.audit()
        self.assertEqual(audit["total_balance_cents"], 10500)
        self.assertEqual(audit["ledger_sum_cents"], 0)
        self.assertGreaterEqual(self.s.balance("alice")["balance_cents"], 0)
        self.assertGreaterEqual(self.s.balance("bob")["balance_cents"], 0)

    def test_concurrent_drain_only_affordable_transfers_succeed(self):
        self.s.create_account("pool", 1000)
        self.s.create_account("sink", 0)
        results, lock = [], threading.Lock()

        def drain(n):
            try:
                self.s.transfer("pool", "sink", 100, f"drain-{n}")
                outcome = "ok"
            except TransferError:
                outcome = "rejected"
            with lock:
                results.append(outcome)

        threads = [threading.Thread(target=drain, args=(n,)) for n in range(30)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        self.assertEqual(results.count("ok"), 10)        # exactly 1000/100
        self.assertEqual(self.s.balance("pool")["balance_cents"], 0)
        self.assertEqual(self.s.balance("sink")["balance_cents"], 1000)

    def test_validation(self):
        cases = [
            ("alice", "alice", 100, "k"),      # same account
            ("alice", "bob", 0, "k"),          # zero
            ("alice", "bob", -5, "k"),         # negative
            ("alice", "bob", 10.5, "k"),       # float money
            ("alice", "bob", True, "k"),       # bool is not an amount
            ("alice", "bob", 100, ""),         # missing idempotency key
        ]
        for args in cases:
            with self.assertRaises(TransferError, msg=str(args)):
                self.s.transfer(*args)
        with self.assertRaises(TransferError) as ctx:
            self.s.transfer("alice", "nobody", 100, "k9")
        self.assertEqual(ctx.exception.status, 404)
        with self.assertRaises(TransferError):
            self.s.create_account("alice", 0)  # duplicate

    def test_http_health_and_flow(self):
        server = ThreadingHTTPServer(("127.0.0.1", 0), make_handler(self.s))
        threading.Thread(target=server.serve_forever, daemon=True).start()
        base = f"http://127.0.0.1:{server.server_address[1]}"
        try:
            with urllib.request.urlopen(base + "/health") as r:
                self.assertEqual(json.load(r), {"status": "ok"})
            req = urllib.request.Request(
                base + "/transfers", method="POST",
                data=json.dumps({"from_id": "alice", "to_id": "bob",
                                 "amount_cents": 100,
                                 "idempotency_key": "http-1"}).encode(),
                headers={"Content-Type": "application/json"})
            with urllib.request.urlopen(req) as r:
                self.assertEqual(r.status, 201)
            with urllib.request.urlopen(base + "/accounts/bob") as r:
                self.assertEqual(json.load(r)["balance_cents"], 600)
        finally:
            server.shutdown()


if __name__ == "__main__":
    unittest.main()
