# AGENTS.md

Guidance for AI coding assistants working in this repository — what this library is for, how to use its current API, and the conventions and **security invariants** to preserve when editing it.

## What this library is

`yaaf-common-postgresql` is the PostgreSQL implementation of the `database.IDatabase` and `database.IDatastore` interfaces defined in [`yaaf-common`](https://github.com/go-yaaf/yaaf-common) (`v1.3.1`).
It is a **document store built on top of PostgreSQL JSONB**, not a relational mapper.

- **One table per entity type.** Every table has exactly two columns:
  - `id` — `character varying PRIMARY KEY NOT NULL`
  - `data` — `jsonb NOT NULL default '{}'` (the entity serialized as JSON)
- **Schema-less querying:** entity fields are queried via JSONB path expressions (`data->>'field'`, `data#>>'{nested,field}'`, `data->'arrayField'`), automatically cast using cached reflection metadata, and optionally accelerated by BTREE expression indexes (`CREATE INDEX ... ON "tbl" USING BTREE ((data->>'field'))`).
- **Additional capabilities:**
  - Google Cloud SQL Proxy dialing via `cloudsqlconn` when `config.Get().RdsInstanceName()` is non-empty.
  - Optional entity change event publishing to a `messaging.IMessageBus` (`ENTITY-{Table}-{Key}`).
  - PostgreSQL `LISTEN`/`NOTIFY` real-time subscriptions with keepalive, exponential backoff with cryptographic jitter, and context-aware shutdown.

Module path: `github.com/go-yaaf/yaaf-common-postgresql` · Go **1.26.12** · driver **`github.com/jackc/pgx/v5`** (`v5.14.1`, no legacy `pgconn v1.x`).

> Note: `README.md` and `llms.txt` contain stale details (they omit `context.Context` parameters and mention older Go/driver versions). Trust the code and `go.mod` over those documents.

## How to use it

All public database, query, and notification methods take a `context.Context` (nil contexts are normalized to `context.Background()`).

### 1. Connect and manage lifecycle

URI format: `postgres://user:password@host:port/database_name?sslmode=...&application_name=...` (scheme `postgresql://` is also accepted). `sslmode` defaults to `require`; pass `sslmode=disable` explicitly only for trusted local development.

```go
ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
defer cancel()

// Pick the constructor matching your needs:
//   postgresql.NewPostgresDatabase(ctx, uri)                     -> database.IDatabase
//   postgresql.NewPostgresStore(ctx, uri)                        -> database.IDatastore
//   postgresql.NewPostgresDatabaseWithMessageBus(ctx, uri, bus)  -> database.IDatabase (publishes changes)
db, err := postgresql.NewPostgresDatabase(ctx, os.Getenv("DATABASE_URL"))
if err != nil {
	return err
}
defer db.Close()

// Retries are capped at 10; intervalInSeconds is capped at 60.
if err := db.Ping(ctx, 5, 2); err != nil {
	return err
}
```

The startup `ctx` only bounds dialing/initial ping; the internal lifecycle context is decoupled so a short startup timeout does not cancel later `Subscribe` listeners.

- **Cloud SQL IAM authentication & Private IP:** when `config.Get().RdsInstanceName()` is set and the URI omits a password (e.g. `postgres:///mydb` or `postgres://localhost/mydb`), `cloudsqlconn.WithIAMAuthN()` is enabled automatically (and `cloudsqlconn.WithLazyRefresh()` is added on Cloud Run when `K_SERVICE` is set). If no username is supplied, the service account email is resolved from Application Default Credentials JSON (`client_email`) or the GCP metadata server and formatted for PostgreSQL IAM (stripping `.gserviceaccount.com`). Standard user/password logins remain unchanged. Override auto-detection explicitly with `?iam_auth=true` or `?iam_auth=false`. For Cloud SQL connections without an explicit `sslmode`, `pgx`'s secondary TLS handshake is disabled because `cloudsqlconn` already encrypts traffic via TLS 1.3/mTLS. Pass `?private_ip=true` to dial the instance's VPC Private IP via `cloudsqlconn.WithDefaultDialOptions(cloudsqlconn.WithPrivateIP())` (requires VPC connectivity such as Cloud Run Direct VPC Egress or Serverless VPC Access; returns an error if `RDS_INSTANCE_NAME` is unset).

### 2. Define an entity and factory

Entities implement `entity.Entity` (typically by embedding `entity.BaseEntity` or `entity.BaseEntityEx`), define `TABLE() string`, and provide an `entity.EntityFactory` (`func() entity.Entity`). Query and lookup methods take the **factory**, not an instance.

```go
type Hero struct {
	entity.BaseEntity
	Key     int      `json:"key"`
	Name    string   `json:"name,omitempty"`
	Tags    []string `json:"tags,omitempty"`
	Ignored string   `json:"-"`
}

func (h *Hero) TABLE() string { return "hero" }
func (h *Hero) NAME() string  { return h.Name }
func NewHero() entity.Entity  { return &Hero{} }
```

- For multi-tenant / sharded tables, return a `{key}` placeholder in `TABLE()` (e.g. `"booking_{key}"`) and implement `KEY() string` returning the tenant/shard key. Pass shard keys as trailing `keys ...string` on read/query/delete methods.
- Field type reflection strips `,omitempty` options, skips `json:"-"` and unexported non-embedded fields, supports embedded structs/pointers and nested/slice-of-struct paths (`address.city`, `items[].label`), handles recursive types, and caches results per `reflect.Type` in `entityFieldsCache`.

### 3. DDL, CRUD, bulk, and partial updates

```go
// Create tables and BTREE JSONB expression indexes.
err := db.ExecuteDDL(ctx, map[string][]string{
	"hero": {"name", "key"},
})
// Other DDL helpers: db.DropTable(ctx, "hero"), db.PurgeTable(ctx, "hero")

// Single-entity CRUD (Insert/Update/Upsert/Delete publish to the message bus if configured).
added, err := db.Insert(ctx, hero)
got, err := db.Get(ctx, NewHero, hero.ID())
list, err := db.List(ctx, NewHero, []string{"1", "2"})
exists, err := db.Exists(ctx, NewHero, "1")
updated, err := db.Update(ctx, got)
upserted, err := db.Upsert(ctx, got)
err = db.Delete(ctx, NewHero, "1")

// Bulk operations (BulkUpdate and BulkUpsert run inside a single pgx.Tx).
affected, err := db.BulkInsert(ctx, heroes)
affected, err = db.BulkUpdate(ctx, heroes)
affected, err = db.BulkUpsert(ctx, heroes)
affected, err = db.BulkDelete(ctx, NewHero, []string{"1", "2"})

// Partial JSONB updates (BulkSetFields uses a temp table ON COMMIT DROP in one pgx.Tx).
err = db.SetField(ctx, NewHero, "1", "name", "Batman")
err = db.SetFields(ctx, NewHero, "1", map[string]any{"name": "Batman", "key": 2})
affected, err = db.BulkSetFields(ctx, NewHero, "key", map[string]any{"1": 10, "2": 20})
```

### 4. Querying and analytics

Start every query with `db.Query(factory)`:

- **Builder methods:** `Filter`, `MatchAll` (AND), `MatchAny` (OR), `Range(field, from, to)`, `Sort("field"` / `"field+"` / `"field-"`), `Page(n)` (1-based), `Limit(n)`, `Apply(func(entity.Entity) entity.Entity)`.
- **Execution methods:** `Find`, `FindSingle` (does not mutate `limit`), `List`, `Select`, `Count`, `GetMap`, `GetIDs`, `Aggregation`, `GroupCount`, `GroupAggregation`, `Histogram`, `Histogram2D`, `Delete` (uses a `ctid IN (SELECT ...)` subquery when `Limit` is set), `SetField`, `SetFields`, `ToString`.

```go
// Filtering, sorting, pagination, and sharding.
heroes, total, err := db.Query(NewHero).
	MatchAll(
		database.F("key").Gte(1),
		database.F("tags").Contains("vip"),
	).
	Sort("key-").
	Page(1).
	Limit(50).
	Find(ctx) // pass trailing shard key(s) for "{key}" tables

// Subquery, array element LIKE, and CIDR matching.
sub := db.Query(NewMember).Filter(database.F("accountId").Eq(accountID))
users, _, err := db.Query(NewUser).
	Filter(database.F("id").InSubQuery("userId", sub)).
	Filter(database.F("simCards[].ip").Like("10.0.")).
	Filter(database.F("ip").In("10.0.0.0/24")).
	Find(ctx, accountID)

// Projection with typed values (via rows.Values(); handles NULLs and native Go types).
rows, err := db.Query(NewHero).
	Select(ctx, "id", "data->>'name' as hero_name")
```

### 5. Change notifications

- **Message bus publishing:** construct with `NewPostgresDatabaseWithMessageBus(ctx, uri, bus)`. Mutations call `publishChange`, publishing `messaging.EntityMessage` to topic `ENTITY-{Table}-{Key}`.
- **PostgreSQL `LISTEN`/`NOTIFY`:** type-assert to `*postgresql.PostgresDatabase` and call `Subscribe`:

```go
pgDB := db.(*postgresql.PostgresDatabase)
err := pgDB.Subscribe(subCtx, NewHero, func(np postgresql.NotificationPayload) {
	// np.Operation is "INSERT", "UPDATE", or "DELETE"; np.ID and np.Entity are populated.
})
```

Cancelling `subCtx` or calling `db.Close()` stops the listener and executes a bounded `UNLISTEN *` cleanup.

### 6. Raw SQL pass-throughs

```go
affected, err := db.ExecuteSQL(ctx, `UPDATE "hero" SET data = data || $1::jsonb WHERE id = $2`, `{"key":9}`, "1")
rows, err := db.ExecuteQuery(ctx, "custom", `SELECT id, data->>'name' AS name FROM "hero" WHERE id = $1`, "1")
```

Always pass user data via `$1, $2, ...` bind parameters in `args`, never via `fmt.Sprintf`.

## Layout

```
postgresql/
  postgres_database.go               # IDatabase/IDatastore: pool lifecycle, URI parsing, CRUD, bulk, DDL, SetField(s)
  postgres_database_query.go         # IQuery: Find/FindSingle/Select/Count/Aggregation/Histogram/GroupBy/Delete/SetFields
  postgres_database_query_helper.go  # SQL building, identifier validators, CIDR/JSONB filters, cached reflection
  postgres_database_notifications.go # LISTEN/NOTIFY pub-sub (Subscribe + trigger DDL)
  postgres_database_test.go          # Offline unit tests (no Docker/Postgres required)
test/                                # Docker-based integration tests (require live Postgres/Redis)
  model/                             # Sample entities used by tests
```

There is **no `internal/` package** — everything public lives under `postgresql/`.

## Build / test / verify

```bash
gofmt -l .                     # should print nothing (tabs, standard Go formatting)
go build ./...                 # must stay green
go vet ./...                   # must stay green
CI=true go test -race -v ./... # runs offline unit tests in postgresql/ with -race; skips live DB tests in test/
```

Tests under `test/` are **integration tests requiring running PostgreSQL (and Redis for `postgresql_bus_test.go`)** and skip when `CI` is set (they call `skipCI(t)` / check `os.Getenv("CI")`, or spin up Docker containers via `utils.DockerUtils()`).

- Provide a DB connection to `test/` via `TEST_DB_URI`, e.g. `export TEST_DB_URI="postgres://user:pwd@localhost:5432/test_db"`. Tests skip when unset.
- **Never hardcode real credentials or host IPs** in test files (this repo had a leaked credential incident — keep secrets in env vars only).

## Security invariants — READ BEFORE EDITING QUERY CODE

This library builds SQL with `fmt.Sprintf`. The rules below are load-bearing; violating them reintroduces SQL injection or credential leaks.

1. **Values are always bind parameters (`$1`, `$2`, …), never interpolated.**
   Use `pgx` placeholders and pass values through `args`. Do not interpolate values into SQL strings, even inside quoted literals. For JSONB values, encode with `json.Marshal` and bind as `$N::jsonb` (see `SetField`, `Contains`, `NotContains`). For CIDR checks, bind as `$N::cidr` (see `buildFilterIn`).

2. **Identifiers cannot be bind parameters, so MUST be validated before interpolation:**
   - **Field names:** validate with `isSafeFieldName` (`[A-Za-z0-9_.[]]`, 1–256 bytes). `getCastField` collapses unsafe names to `'__invalid_field__'`. Aggregation/group/histogram, `SetField`, `SetFields`, `BulkSetFields`, `ExecuteDDL`, `buildFilterArrayLike`, and `buildSubQueryFilter` validate field names explicitly.
   - **Table names:** validate resolved table names with `isSafeTableName` (`[A-Za-z0-9_.-]`, 1–256 bytes, no `--`) in every CRUD, bulk, DDL, query execution, and subquery path.
   - **`Select` projections:** validate each item with `isSafeSelectField` (plain safe field name or `data->`/`->>`/`#>`/`#>>` expression, optionally with `AS <identifier>`).

3. **`ExecuteSQL` / `ExecuteQuery` are raw pass-throughs.** Callers are responsible for the SQL string; always pass values through `args` as bind parameters.

4. **Connection security:** `convertConnectionString` honors `sslmode` from the URI and defaults to `require`. Never hardcode `sslmode=disable`. Quote every libpq parameter value with `quoteLibpqValue` to prevent parameter injection. Unwrap `*url.Error` and use `uri.Redacted()` so raw URIs/passwords never appear in errors or logs.

5. **LISTEN/NOTIFY & randomness:** validate channel and trigger table names with `isSafeChannel` (`^[A-Za-z_][A-Za-z0-9_]*$`, 1–128 bytes) before interpolating into `LISTEN` or trigger DDL. Use `crypto/rand` (not `math/rand`) for backoff jitter and temporary table names (`randomTempTableName`).

## Conventions

- **Imports:** use standard `"github.com/go-yaaf/yaaf-common/entity"` imports (no dot imports).
- **Context:** accept `ctx context.Context` first on I/O methods and constructors, normalize with `normalizeContext(ctx)`, and propagate `ctx` through `pgx`/dialer/bus calls. Use `context.WithoutCancel(ctx)` for deferred transaction rollbacks and a bounded timeout context for `UNLISTEN *` cleanup.
- **Transactions & rows:** inside a `pgx.Tx`, execute statements on `tx.Exec` (not `dbs.poolDb.Exec`), defer rollback with `context.WithoutCancel(ctx)`, always `defer rows.Close()` immediately after `Query`, and check `rows.Err()` after every `for rows.Next()` loop.
- **Errors:** return errors (never panic in library code except the unimplemented `AdvancedQuery` stub). Wrap causes with `fmt.Errorf("...: %w", err)` and check the freshly returned error variable (not a shadowed outer `err`).
- **Style:** keep new code in the existing `// region …` / `// endregion` banner style and match surrounding naming. Update GoDoc comments on exported symbols.

## Gotchas

- `IQuery` builder methods mutate receiver state, so do not share a single query instance concurrently across goroutines. Execution methods (`Find`, `FindSingle`, `Count`, `buildCriteria`) do **not** mutate `allFilters`, `keys`, or `limit`, so repeating a build on the same query is safe.
- `getCastField` only casts fields present in the cached reflected entity field map (`entityFieldsToTypesMap`); unknown-but-safe names fall through as native column references (intended for native-indexed columns).
- `BulkSetFields` runs `CREATE TEMP TABLE ... ON COMMIT DROP`, bulk `INSERT`, and `UPDATE` inside a single `pgx.Tx` so all steps share one connection and clean up automatically on commit or rollback.
- Several `IDatastore` index methods (`IndexExists`, `CreateIndex`, `CreateEntityIndex`, `ListIndices`, `DropIndex`) are intentionally unimplemented and return `false` / `"not implemented"`. `AdvancedQuery` is unsupported and panics.

## When making changes

- After editing, run `gofmt -l .`, `go build ./...`, `go vet ./...`, and `CI=true go test -race -v ./...`.
- Add offline unit tests in `postgresql/postgres_database_test.go` for new SQL-building, validation, or parsing logic.
- If you touch query/SQL construction, connection parsing, or notifications, re-check the five security invariants above.
- Do not commit or push unless explicitly asked. If asked, branch off `main` first.
