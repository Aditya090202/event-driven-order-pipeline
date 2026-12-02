# Study guide: Slice 1 (W1-1 and W1-2, order-api writes an order)

Goal: `POST /orders` saves an order **and** its outbox row in one Postgres
transaction, and `GET /orders/{id}` reads it back. No Kafka needed for this slice.

Concepts only. You write the code. Budget about 1 hour of reading, then build.

## 1. Go HTTP server (`net/http`)

**What to understand**
- A handler is `func(w http.ResponseWriter, r *http.Request)`. Everything you send
  back goes through `w`; everything you receive is in `r`.
- Go 1.22+ routing: patterns like `"POST /orders"` and `"GET /orders/{id}"`, read
  with `r.PathValue("id")`. The existing stub already uses this style.
- **Order of operations on `w`:** headers first, then `WriteHeader(status)`, then
  the body. After the body starts, the status can't change. A common bug is
  writing the body and then trying to set the status.
- The request context: `r.Context()` is cancelled if the client disconnects. Pass it
  to every DB call so abandoned requests stop work.

**Questions to answer before coding**
- Which status code for: bad JSON, valid JSON but invalid fields, unknown account,
  success, order not found, database down? (400 / 422 / 404 / 202 / 500 are the
  candidates; decide and be consistent.)
- Why 202 Accepted and not 201 Created for this API? (Hint: what has *not* happened
  yet when you respond?)

## 2. JSON in Go (`encoding/json`)

**What to understand**
- Struct tags (`json:"account_id"`) map JSON names to fields.
- `json.NewDecoder(r.Body).Decode(&v)` for requests; `json.NewEncoder(w).Encode(v)`
  for responses. Set `Content-Type: application/json` yourself.
- `DisallowUnknownFields()` makes typos in the client's body an error instead of
  silently ignored.
- Decoding only checks *shape*. Business rules (`side` is buy or sell, `qty > 0`,
  non-empty symbol) are your validation code. The DB `CHECK` constraints are a
  second line of defence, not the first.
- Limit the body size with `http.MaxBytesReader` so one request can't send 1 GB.

**Question:** which validation belongs in Go and which in the schema? Look at the
`CHECK` constraints in `migrations/001_init.sql` and decide why you want both.

## 3. Postgres with pgx v5

**Setup:** `go get github.com/jackc/pgx/v5` (not in `go.mod` yet).

**What to understand**
- `pgxpool.Pool` is a pool of connections, safe to share across goroutines. Create
  it once in `main`, not per request. `config.DatabaseURL()` gives the URL.
- Core calls: `pool.Exec` (no rows back), `pool.QueryRow(...).Scan(...)` (one row),
  `pool.Query` (many rows; always close it).
- Always use placeholders (`$1`, `$2`), never string formatting, to avoid SQL
  injection.
- `pgx.ErrNoRows` is returned by `Scan` when `QueryRow` finds nothing. That's how
  `GET /orders/{id}` knows to return 404.
- Types: UUID columns work with `github.com/google/uuid` values (already in
  `go.mod`). `NUMERIC` is trickiest: read the pgx docs on numeric handling before
  scanning `fill_price`, which is also nullable (so you need a pointer or a pgx
  null-aware type).
- Errors from Postgres carry a code. A foreign-key violation (unknown `account_id`)
  is `23503`. Look up `pgconn.PgError` to see how to detect it.

## 4. Transactions: the heart of W1-1

**What to understand**
- A transaction makes several statements all-or-nothing. Here: the `orders` insert
  and the `outbox` insert either both exist or neither does. That's the entire
  reason the outbox pattern works.
- Shape: `tx, err := pool.Begin(ctx)` (or `BeginTx`), `defer tx.Rollback(ctx)`,
  do the work using `tx` (not `pool`!), then `tx.Commit(ctx)`.
- Why `defer tx.Rollback` is safe even after a successful commit: rollback on a
  finished transaction returns an error you can ignore. Why it's needed: any early
  `return` on an error would otherwise leave the transaction open and hold a
  connection.
- **Classic bug:** using `pool.Exec` inside the transaction by accident. That runs
  on a different connection, outside the transaction, and breaks the guarantee
  without any error.

**Questions to answer**
- If the process is killed after the `INSERT INTO orders` but before `Commit`, what
  is in the database afterwards? Why?
- If `Commit` succeeds but the response to the client is lost, what should a client
  that retries expect? (You don't have to solve this now, but note it. It's a good
  idea for the README.)

## 5. The outbox row

**What to understand**
- You insert the event into `outbox` as a *row*, not into Kafka. Look at its columns:
  `event_id`, `topic`, `key`, `payload` (JSONB), `sent_at`.
- The payload is the JSON of an `events.Envelope`. Read `internal/events/events.go`:
  `events.New(events.TypeOrderPlaced, events.OrderPlaced{...})` builds it with a
  fresh `EventID`.
- **Two different UUIDs:** the *order ID* (`orders.id`, inside the event data) and
  the *event ID* (`outbox.event_id`, on the envelope). Decide which you generate
  where. In Weekend 2, consumers dedupe on the **event ID**. Think about why the
  order ID isn't the right thing to dedupe on.
- `key` is the `account_id`. Keep in mind why: it decides the Kafka partition later.

## 6. Graceful shutdown (small, but do it now)

- `http.Server` with `Shutdown(ctx)` finishes in-flight requests before exiting.
- `signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)` gives you a context
  that is cancelled on Ctrl-C.
- Close the pool on the way out. You'll reuse this pattern in all three services,
  and the relay goroutine in W1-3 will need the same context.

## 7. How to test it (no Kafka required)

1. `make up`, then `make api`.
2. Happy path: the curl from `docs/PLAN.md`. Expect 202 and an order ID.
3. In `make psql`: `select * from orders;` and `select event_id, topic, key, sent_at
   from outbox;`. You should see one of each, with `sent_at` empty.
4. Bad cases: malformed JSON, `qty: 0`, `side: "hold"`, missing field, unknown
   `account_id`. Each should give a clear 4xx and leave **no rows** in either table.
5. `GET /orders/{id}` for the ID you got back, and for a random UUID (404).
6. Stretch check: temporarily make the outbox insert fail (e.g. a bad column name)
   and confirm no order row is left behind. That's the transaction proving itself.
7. Optional: write a table-driven Go test for your validation function. It needs no
   database and is a good habit for the chaos work later.

## Reading list

Check `docs/RESOURCES.md` first for the project's links. Beyond those, these are
the pages to search for:
- Go standard library: `net/http` (ServeMux patterns), `encoding/json`
- pgx v5 docs: `pgxpool`, transactions, and the `pgconn.PgError` type
- "Transactional outbox pattern" (microservices.io has a short write-up)

## Done when

- [ ] `POST /orders` returns 202 with an order ID and creates exactly one `orders`
      row and one unsent `outbox` row
- [ ] Every bad input returns a 4xx and writes nothing
- [ ] `GET /orders/{id}` returns the order or 404
- [ ] Ctrl-C shuts the server down cleanly
- [ ] You can explain in two sentences why both inserts share one transaction
