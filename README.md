# Money Transfer Service

Atomic account-to-account transfers with a double-entry ledger, overdraft
protection, deadlock-free locking and idempotent retries.

Python 3 standard library only, SQLite for storage. No dependencies.
All money is integer cents — floats never touch a balance.

## The lesson

Moving money looks like two updates (`A -= x`, `B += x`). Production bugs
come from everything around those two lines:

- **Atomicity.** Debit, credit, the transfer record and both ledger rows
  commit in one transaction. A crash in the middle changes nothing.
- **Double-entry ledger.** Every transfer writes two rows: `-amount` for the
  sender, `+amount` for the receiver. The ledger always sums to zero, total
  money is conserved, and any balance can be audited by replaying entries.
  This is the same principle real accounting systems use.
- **Check-then-act races.** "Does A have enough?" must be answered inside
  the same transaction as the debit, or two concurrent transfers both pass
  against one balance and the account overdrafts.
- **Deadlocks.** If A→B locks A then B while B→A locks B then A, both wait
  forever. Always acquiring account locks in sorted id order makes that
  cycle impossible.
- **Idempotency.** Networks retry. A client that sends the same
  `idempotency_key` twice gets the original transfer back, not a second
  charge. Reusing the key with different parameters is a `409`.

## Architecture

```
POST /transfers ─▶ validate ─▶ lock accounts (sorted order)
                               └▶ BEGIN IMMEDIATE
                                  check funds · debit · credit
                                  insert transfer + 2 ledger rows
                                  COMMIT (or full rollback)
GET /audit ─▶ total balance (conserved) · ledger sum (always 0) · count
```

Tables: `accounts(id, balance_cents)`, `transfers(…, idempotency_key UNIQUE)`,
`ledger(transfer_id, account_id, delta_cents)`.

## API

| Method | Path | Body | Notes |
|---|---|---|---|
| GET | `/health` | — | `{"status":"ok"}` |
| POST | `/accounts` | `id`, optional `initial_balance_cents` | 409 if it exists |
| GET | `/accounts/{id}` | — | balance |
| GET | `/accounts/{id}/ledger` | — | newest entries first |
| POST | `/transfers` | `from_id`, `to_id`, `amount_cents`, `idempotency_key` | 201; 200 on idempotent retry; 409 key reuse with other params; 422 insufficient funds |
| GET | `/audit` | — | conservation check |

```bash
python3 app.py &                                   # PORT=8011 default

curl -s -X POST localhost:8011/accounts -H 'Content-Type: application/json' \
  -d '{"id": "alice", "initial_balance_cents": 10000}'
curl -s -X POST localhost:8011/accounts -H 'Content-Type: application/json' \
  -d '{"id": "bob", "initial_balance_cents": 500}'

curl -s -X POST localhost:8011/transfers -H 'Content-Type: application/json' -d '{
  "from_id": "alice", "to_id": "bob", "amount_cents": 2500,
  "idempotency_key": "invoice-1001-payment"}'

curl -s localhost:8011/accounts/alice
curl -s localhost:8011/accounts/alice/ledger
curl -s localhost:8011/audit
```

## Run / test

```bash
python3 app.py            # PORT and DB_PATH env vars optional
python3 -m unittest -v    # 9 tests
```

Tests cover the happy path, insufficient funds leaving state untouched,
idempotent retry, key-reuse conflicts, ledger conservation, 400 concurrent
opposite-direction transfers with no deadlock, 30 threads draining an
account where exactly the affordable transfers succeed, validation
(including rejecting float/bool amounts), and the HTTP flow.

## Scaling this to production (honest notes)

Single-node SQLite with in-process locks; no PostgreSQL or Redis is used.
The design carries over directly:

- **PostgreSQL**: replace the in-process locks with
  `SELECT … FOR UPDATE` on both account rows, still in sorted order, inside
  one transaction. The ledger schema is unchanged.
- **Sharding** accounts across databases breaks the single transaction —
  that is where two-phase commit or saga-style compensating transfers (and
  their failure modes) enter. Most systems avoid it by keeping a ledger in
  one strongly-consistent store as long as possible.
- **Real ledgers** add account types (asset/liability), multi-currency,
  holds/authorizations, and derive balances from entries with periodic
  snapshots instead of trusting a stored balance column.
- **Throughput** on one hot account is bounded by row-lock contention;
  production systems batch or use append-only entry streams with
  materialized balances.
