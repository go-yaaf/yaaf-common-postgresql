package postgresql

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-yaaf/yaaf-common/database"
	"github.com/go-yaaf/yaaf-common/entity"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type testEmbedded struct {
	BaseField string `json:"baseField,omitempty"`
	Hidden    string `json:"-"`
}

type testNested struct {
	City string `json:"city"`
}

type testTag struct {
	Label string `json:"label"`
}

type testEntity struct {
	entity.BaseEntity
	testEmbedded
	*testTag
	Name       string      `json:"name,omitempty"`
	Age        int         `json:"age"`
	Score      float64     `json:"score"`
	Active     bool        `json:"active"`
	Tags       []string    `json:"tags"`
	Address    testNested  `json:"address"`
	Items      []testTag   `json:"items"`
	Self       *testEntity `json:"self,omitempty"`
	Skipped    string      `json:"-"`
	NoTag      string
	unexported string
}

func (e *testEntity) TABLE() string { return "test_entity" }
func (e *testEntity) NAME() string  { return e.Name }
func newTestEntity() entity.Entity  { return &testEntity{} }

type testShardedEntity struct {
	entity.BaseEntity
	AccountID string `json:"accountId"`
}

func (e *testShardedEntity) TABLE() string { return "booking_{key}" }
func (e *testShardedEntity) KEY() string   { return e.AccountID }
func newTestShardedEntity() entity.Entity  { return &testShardedEntity{} }

func TestConvertConnectionString(t *testing.T) {
	t.Run("standard URI defaults sslmode to require", func(t *testing.T) {
		driver, connStr, err := convertConnectionString("postgres://alice:secret@db.example.com:5433/mydb?application_name=myapp")
		require.NoError(t, err)
		assert.Equal(t, "pgx", driver)
		assert.Contains(t, connStr, "sslmode='require'")
		assert.Contains(t, connStr, "application_name='myapp'")

		cfg, err := pgxpool.ParseConfig(connStr)
		require.NoError(t, err)
		assert.Equal(t, "db.example.com", cfg.ConnConfig.Host)
		assert.Equal(t, uint16(5433), cfg.ConnConfig.Port)
		assert.Equal(t, "mydb", cfg.ConnConfig.Database)
		assert.Equal(t, "alice", cfg.ConnConfig.User)
		assert.Equal(t, "secret", cfg.ConnConfig.Password)
	})

	t.Run("postgresql scheme and explicit sslmode", func(t *testing.T) {
		_, connStr, err := convertConnectionString("postgresql://alice:secret@db.example.com/mydb?sslmode=verify-full")
		require.NoError(t, err)
		assert.Contains(t, connStr, "sslmode='verify-full'")
		assert.Contains(t, connStr, "port='5432'")
	})

	t.Run("missing userinfo does not panic", func(t *testing.T) {
		_, connStr, err := convertConnectionString("postgres://localhost:5432/mydb")
		require.NoError(t, err)
		assert.Contains(t, connStr, "user='' password=''")
		cfg, err := pgxpool.ParseConfig(connStr)
		require.NoError(t, err)
		assert.Equal(t, "", cfg.ConnConfig.Password)
	})

	t.Run("special characters in password cannot inject libpq params", func(t *testing.T) {
		rawPass := `p'w\d sslmode=disable`
		uri := "postgres://alice:" + "p%27w%5Cd%20sslmode%3Ddisable" + "@db.example.com:5432/mydb"
		_, connStr, err := convertConnectionString(uri)
		require.NoError(t, err)

		cfg, err := pgxpool.ParseConfig(connStr)
		require.NoError(t, err)
		assert.Equal(t, rawPass, cfg.ConnConfig.Password)
		assert.NotNil(t, cfg.ConnConfig.TLSConfig, "sslmode must remain require despite injection attempt")
	})

	t.Run("malformed URI error does not leak password", func(t *testing.T) {
		_, _, err := convertConnectionString("postgres://alice:supersecret%ZZ@db.example.com/mydb")
		require.Error(t, err)
		assert.NotContains(t, err.Error(), "supersecret")
	})

	t.Run("invalid scheme rejected", func(t *testing.T) {
		_, _, err := convertConnectionString("mysql://alice:secret@db.example.com/mydb")
		require.Error(t, err)
	})
}

func TestTableName(t *testing.T) {
	assert.Equal(t, "hero", tableName("hero"))
	assert.Equal(t, "booking_acct1", tableName("booking_{key}", "acct1"))
	assert.Equal(t, "booking", tableName("booking_{key}"))
	assert.Equal(t, "booking", tableName("booking__{key}"))
	assert.Equal(t, "booking", tableName("booking-{key}"))
	assert.Equal(t, "", tableName("{key}"))
	assert.Equal(t, "", tableName("{tenant}"))
	assert.Equal(t, "insight", tableName("insight-{accountId}-{YYYY}.{MM}"))
}

func TestIdentifierValidators(t *testing.T) {
	t.Run("isSafeFieldName", func(t *testing.T) {
		assert.True(t, isSafeFieldName("name"))
		assert.True(t, isSafeFieldName("address.city"))
		assert.True(t, isSafeFieldName("simCards[].ip"))
		assert.False(t, isSafeFieldName(""))
		assert.False(t, isSafeFieldName("name' OR '1'='1"))
		assert.False(t, isSafeFieldName("name; DROP TABLE users"))
		assert.False(t, isSafeFieldName("name--comment"))
		assert.False(t, isSafeFieldName(strings.Repeat("a", 257)))
	})

	t.Run("isSafeTableName", func(t *testing.T) {
		assert.True(t, isSafeTableName("users"))
		assert.True(t, isSafeTableName("booking_tenant-1.v2"))
		assert.False(t, isSafeTableName(""))
		assert.False(t, isSafeTableName(`users"; DROP TABLE users; --`))
		assert.False(t, isSafeTableName("users--bad"))
		assert.False(t, isSafeTableName("users name"))
		assert.False(t, isSafeTableName(strings.Repeat("t", 257)))
	})

	t.Run("isSafeChannel", func(t *testing.T) {
		assert.True(t, isSafeChannel("hero_changes"))
		assert.True(t, isSafeChannel("_chan1"))
		assert.False(t, isSafeChannel(""))
		assert.False(t, isSafeChannel("1bad"))
		assert.False(t, isSafeChannel("bad-hyphen"))
		assert.False(t, isSafeChannel("hero; DROP TABLE hero"))
		assert.False(t, isSafeChannel(strings.Repeat("c", 129)))
	})

	t.Run("isSafeSelectField", func(t *testing.T) {
		assert.True(t, isSafeSelectField("id"))
		assert.True(t, isSafeSelectField("data->>'name'"))
		assert.True(t, isSafeSelectField("data->>'name' as user_name"))
		assert.True(t, isSafeSelectField("data->'tags' AS tags"))
		assert.True(t, isSafeSelectField("data#>>'{address,city}' as city"))
		assert.False(t, isSafeSelectField(""))
		assert.False(t, isSafeSelectField("pg_sleep(5)"))
		assert.False(t, isSafeSelectField("id FROM users; --"))
		assert.False(t, isSafeSelectField("id as a as b"))
		assert.False(t, isSafeSelectField("data->>'a' UNION SELECT password"))
	})
}

func TestEntityFieldsToTypesMap(t *testing.T) {
	fields := entityFieldsToTypesMap(newTestEntity)
	assert.Equal(t, "string", fields["name"])
	assert.Equal(t, "int", fields["age"])
	assert.Equal(t, "float64", fields["score"])
	assert.Equal(t, "bool", fields["active"])
	assert.Equal(t, "string", fields["baseField"])
	assert.Equal(t, "string", fields["label"])
	assert.Equal(t, "string", fields["address.city"])
	assert.Equal(t, "string", fields["items[].label"])
	assert.Equal(t, "string", fields["NoTag"])
	_, hasSkipped := fields["Skipped"]
	assert.False(t, hasSkipped)
	_, hasHidden := fields["Hidden"]
	assert.False(t, hasHidden)
	_, hasUnexported := fields["unexported"]
	assert.False(t, hasUnexported)
	_, hasNameOmit := fields["name,omitempty"]
	assert.False(t, hasNameOmit)

	// Verify concurrent cache reads/writes are race-free.
	var wg sync.WaitGroup
	for range 16 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			m := entityFieldsToTypesMap(newTestEntity)
			assert.Equal(t, "int", m["age"])
		}()
	}
	wg.Wait()
}

func TestQueryBuilderFixes(t *testing.T) {
	db := &PostgresDatabase{}

	t.Run("Range does not mutate allFilters across repeated builds", func(t *testing.T) {
		q := db.Query(newTestEntity).Range("age", 10, 20).(*postgresDatabaseQuery)
		sql1, args1 := q.buildStatement()
		sql2, args2 := q.buildCountStatement("", "count")
		assert.Equal(t, 1, strings.Count(sql1, "BETWEEN"))
		assert.Equal(t, 1, strings.Count(sql2, "BETWEEN"))
		assert.Equal(t, []any{entity.Timestamp(10), entity.Timestamp(20)}, args1)
		assert.Equal(t, []any{entity.Timestamp(10), entity.Timestamp(20)}, args2)
		assert.Empty(t, q.allFilters)
	})

	t.Run("Contains and NotContains use JSONB arrow operator", func(t *testing.T) {
		q := db.Query(newTestEntity).(*postgresDatabaseQuery)
		sqlC, argsC := q.buildFilter(database.F("tags").Contains("vip"), 1)
		assert.Equal(t, "((data->'tags') @> $1::jsonb)", sqlC)
		assert.Equal(t, []any{`["vip"]`}, argsC)

		sqlNC, argsNC := q.buildFilter(database.F("tags").NotContains("vip"), 1)
		assert.Equal(t, "(NOT (data->'tags') @> $1::jsonb)", sqlNC)
		assert.Equal(t, []any{`["vip"]`}, argsNC)

		sqlNested, _ := q.buildFilter(database.F("address.city").NotContains("NYC"), 1)
		assert.Equal(t, "(NOT (data#>'{address,city}') @> $1::jsonb)", sqlNested)
	})

	t.Run("Between guards fewer than 2 values", func(t *testing.T) {
		q := db.Query(newTestEntity).(*postgresDatabaseQuery)
		sqlPart, args := q.buildFilter(database.F("age").Between(10, 20), 1)
		assert.Equal(t, "((data->>'age')::BIGINT BETWEEN $1 AND $2)", sqlPart)
		assert.Equal(t, []any{10, 20}, args)

		// Empty/short filter via direct QueryFilter mock
		short := &fakeFilter{field: "age", op: database.Between, values: []any{10}}
		sqlPart, args = q.buildFilter(short, 1)
		assert.Empty(t, sqlPart)
		assert.Nil(t, args)
	})

	t.Run("In and NotIn handle nil values without panic", func(t *testing.T) {
		q := db.Query(newTestEntity).(*postgresDatabaseQuery)
		sqlIn, argsIn := q.buildFilter(database.F("name").In(nil, "a"), 1)
		assert.Contains(t, sqlIn, "ANY($1)")
		assert.Equal(t, []any{[]any{nil, "a"}}, argsIn)

		sqlNotIn, argsNotIn := q.buildFilter(database.F("name").NotIn(nil, []string{"x", "y"}), 1)
		assert.Contains(t, sqlNotIn, "ANY ($1)")
		assert.Equal(t, []any{[]any{nil, "x", "y"}}, argsNotIn)
	})

	t.Run("Select rejects SQL injection field expressions", func(t *testing.T) {
		_, err := db.Query(newTestEntity).Select(context.Background(), "id FROM test_entity; DROP TABLE test_entity; --")
		require.Error(t, err)
		assert.Contains(t, err.Error(), "invalid select field")
	})

	t.Run("nil filters are ignored safely", func(t *testing.T) {
		q := db.Query(newTestEntity).Filter(nil).MatchAll(nil).MatchAny(nil).(*postgresDatabaseQuery)
		assert.Empty(t, q.allFilters)
		assert.Empty(t, q.anyFilters)
	})

	t.Run("subquery validates table name and propagates shard keys", func(t *testing.T) {
		sub := db.Query(newTestShardedEntity)
		q := db.Query(newTestEntity).Filter(database.F("id").InSubQuery("id", sub)).(*postgresDatabaseQuery)
		sqlState, _ := q.buildStatement("acct1")
		assert.Contains(t, sqlState, `"booking_acct1"`)

		badSQL, _ := q.buildStatement(`acct1"; DROP TABLE x; --`)
		assert.NotContains(t, badSQL, "DROP TABLE")
	})

	t.Run("CIDR filter matches valid CIDR with bind parameter", func(t *testing.T) {
		q := db.Query(newTestEntity).(*postgresDatabaseQuery)
		sqlCIDR, argsCIDR := q.buildFilter(database.F("ip").In("10.0.0.0/24"), 1)
		assert.Equal(t, "((ip)::inet <<= $1::cidr)", sqlCIDR)
		assert.Equal(t, []any{"10.0.0.0/24"}, argsCIDR)

		sqlList, argsList := q.buildFilter(database.F("name").In("a", "b"), 1)
		assert.Equal(t, "(data->>'name' = ANY($1))", sqlList)
		assert.Equal(t, []any{[]any{"a", "b"}}, argsList)
	})

	t.Run("buildStatementWithLimit does not mutate query limit", func(t *testing.T) {
		q := db.Query(newTestEntity).Limit(50).(*postgresDatabaseQuery)
		sqlSingle, _ := q.buildStatementWithLimit(1)
		assert.Contains(t, sqlSingle, "LIMIT 1")
		assert.Equal(t, 50, q.limit)
		sqlAgain, _ := q.buildStatement()
		assert.Contains(t, sqlAgain, "LIMIT 50")
	})

	t.Run("buildDeleteStatement handles limit with ctid subquery", func(t *testing.T) {
		qNoLimit := db.Query(newTestEntity).Filter(database.F("name").Eq("alice")).(*postgresDatabaseQuery)
		sqlNoLimit, argsNoLimit := qNoLimit.buildDeleteStatement()
		assert.Equal(t, `DELETE FROM "test_entity" WHERE (data->>'name' = $1)`, sqlNoLimit)
		assert.Equal(t, []any{"alice"}, argsNoLimit)

		qLimit := db.Query(newTestEntity).Filter(database.F("name").Eq("alice")).Sort("age-").Limit(10).(*postgresDatabaseQuery)
		sqlLimit, argsLimit := qLimit.buildDeleteStatement()
		assert.Equal(t, `DELETE FROM "test_entity" WHERE ctid IN (SELECT ctid FROM "test_entity" WHERE (data->>'name' = $1) ORDER BY  (data->>'age')::BIGINT DESC LIMIT 10)`, sqlLimit)
		assert.Equal(t, []any{"alice"}, argsLimit)
	})

	t.Run("Sort handles +, -, and bare fields", func(t *testing.T) {
		q := db.Query(newTestEntity).Sort("name+").Sort("age-").Sort("score").(*postgresDatabaseQuery)
		assert.Equal(t, []string{"name", "score"}, q.ascOrders)
		assert.Equal(t, []string{"age"}, q.descOrders)
		order := q.buildOrder()
		assert.Contains(t, order, "ASC")
		assert.Contains(t, order, "DESC")
	})
}

func TestJitteredBackoff(t *testing.T) {
	base := 250 * time.Millisecond
	maxCap := 15 * time.Second

	d0 := jittered(base, 0, 6, maxCap)
	assert.GreaterOrEqual(t, d0, 250*time.Millisecond)
	assert.Less(t, d0, 500*time.Millisecond)

	d3 := jittered(base, 3, 6, maxCap)
	assert.GreaterOrEqual(t, d3, 2*time.Second)
	assert.Less(t, d3, 2250*time.Millisecond)

	dHigh := jittered(base, 20, 6, maxCap)
	assert.GreaterOrEqual(t, dHigh, maxCap)
	assert.Less(t, dHigh, maxCap+250*time.Millisecond)
}

func TestLifecycleSafety(t *testing.T) {
	var db PostgresDatabase
	assert.NoError(t, db.Close())

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	assert.ErrorIs(t, db.Ping(ctx, 3, 1), context.Canceled)
	assert.Error(t, db.Ping(context.Background(), 1, 1))

	assert.Error(t, db.Subscribe(context.Background(), nil, func(NotificationPayload) {}))
	assert.Error(t, db.Subscribe(context.Background(), newTestEntity, nil))
	assert.ErrorIs(t, db.Subscribe(ctx, newTestEntity, func(NotificationPayload) {}), context.Canceled)

	_, err := NewPostgresDatabase(ctx, "postgres://localhost/mydb")
	assert.ErrorIs(t, err, context.Canceled)
	_, err = NewPostgresStore(ctx, "postgres://localhost/mydb")
	assert.ErrorIs(t, err, context.Canceled)
	_, err = NewPostgresDatabaseWithMessageBus(ctx, "postgres://localhost/mydb", nil)
	assert.ErrorIs(t, err, context.Canceled)
}

func TestRandomTempTableName(t *testing.T) {
	seen := make(map[string]struct{}, 32)
	for range 32 {
		name, err := randomTempTableName()
		require.NoError(t, err)
		assert.True(t, isSafeTableName(name))
		assert.True(t, strings.HasPrefix(name, "ch_"))
		_, dup := seen[name]
		assert.False(t, dup, "generated duplicate temp table name: %s", name)
		seen[name] = struct{}{}
	}
}

func TestFormatCloudSQLIAMUser(t *testing.T) {
	assert.Equal(t, "my-sa@my-proj.iam", formatCloudSQLIAMUser("my-sa@my-proj.iam.gserviceaccount.com"))
	assert.Equal(t, "123456-compute@developer", formatCloudSQLIAMUser("123456-compute@developer.gserviceaccount.com"))
	assert.Equal(t, "my-proj@appspot", formatCloudSQLIAMUser("my-proj@appspot.gserviceaccount.com"))
	assert.Equal(t, "my-sa@my-proj.iam", formatCloudSQLIAMUser("  my-sa@my-proj.iam  "))
	assert.Equal(t, "alice@example.com", formatCloudSQLIAMUser("alice@example.com"))
}

func TestParseConnectionStringIAMOptions(t *testing.T) {
	t.Run("empty host URI without credentials", func(t *testing.T) {
		parsed, err := parseConnectionString("postgres:///mydb")
		require.NoError(t, err)
		assert.Equal(t, "pgx", parsed.driver)
		assert.Equal(t, "", parsed.user)
		assert.Equal(t, "", parsed.password)
		assert.False(t, parsed.hasExplicitSSLMode)
		assert.Nil(t, parsed.iamAuth)
	})

	t.Run("explicit iam_auth true and false", func(t *testing.T) {
		parsedTrue, err := parseConnectionString("postgres://localhost/mydb?iam_auth=true&sslmode=verify-full")
		require.NoError(t, err)
		require.NotNil(t, parsedTrue.iamAuth)
		assert.True(t, *parsedTrue.iamAuth)
		assert.True(t, parsedTrue.hasExplicitSSLMode)

		parsedFalse, err := parseConnectionString("postgres://localhost/mydb?iam_auth=false")
		require.NoError(t, err)
		require.NotNil(t, parsedFalse.iamAuth)
		assert.False(t, *parsedFalse.iamAuth)
	})

	t.Run("invalid iam_auth rejected", func(t *testing.T) {
		_, err := parseConnectionString("postgres://localhost/mydb?iam_auth=notabool")
		require.Error(t, err)
		assert.Contains(t, err.Error(), "iam_auth")
	})

	t.Run("private_ip true, false, and invalid", func(t *testing.T) {
		parsedTrue, err := parseConnectionString("postgres:///mydb?private_ip=true")
		require.NoError(t, err)
		assert.True(t, parsedTrue.privateIP)

		parsedFalse, err := parseConnectionString("postgres:///mydb?private_ip=false")
		require.NoError(t, err)
		assert.False(t, parsedFalse.privateIP)

		_, err = parseConnectionString("postgres:///mydb?private_ip=notabool")
		require.Error(t, err)
		assert.Contains(t, err.Error(), "private_ip")
	})
}

func TestConfigureCloudSQLPool(t *testing.T) {
	const instance = "my-proj:us-central1:my-instance"
	ctx := context.Background()

	parse := func(t *testing.T, uri string) (parsedConnection, *pgxpool.Config) {
		t.Helper()
		parsed, err := parseConnectionString(uri)
		require.NoError(t, err)
		cfg, err := pgxpool.ParseConfig(parsed.connStr)
		require.NoError(t, err)
		return parsed, cfg
	}

	t.Run("direct postgres with user and password leaves config untouched", func(t *testing.T) {
		parsed, cfg := parse(t, "postgres://alice:secret@db.example.com:5432/mydb")
		origTLS := cfg.ConnConfig.TLSConfig
		called := false
		useIAM, opts, err := configureCloudSQLPool(ctx, cfg, parsed, "", func(context.Context) (string, error) {
			called = true
			return "", nil
		})
		require.NoError(t, err)
		assert.False(t, useIAM)
		assert.Empty(t, opts)
		assert.False(t, called)
		assert.Equal(t, origTLS, cfg.ConnConfig.TLSConfig)
		assert.Equal(t, "db.example.com", cfg.ConnConfig.Host)
		assert.Equal(t, "alice", cfg.ConnConfig.User)
		assert.Equal(t, "secret", cfg.ConnConfig.Password)
	})

	t.Run("direct postgres rejects iam_auth=true", func(t *testing.T) {
		parsed, cfg := parse(t, "postgres://localhost/mydb?iam_auth=true")
		_, _, err := configureCloudSQLPool(ctx, cfg, parsed, "", nil)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "RDS_INSTANCE_NAME")
	})

	t.Run("direct postgres rejects private_ip=true", func(t *testing.T) {
		parsed, cfg := parse(t, "postgres://alice:secret@localhost/mydb?private_ip=true")
		_, _, err := configureCloudSQLPool(ctx, cfg, parsed, "", nil)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "RDS_INSTANCE_NAME")
	})

	t.Run("cloud sql with user password and private_ip=true", func(t *testing.T) {
		t.Setenv("K_SERVICE", "")
		parsed, cfg := parse(t, "postgres://alice:secret@localhost/mydb?private_ip=true")
		useIAM, opts, err := configureCloudSQLPool(ctx, cfg, parsed, instance, nil)
		require.NoError(t, err)
		assert.False(t, useIAM)
		assert.Len(t, opts, 1, "expected WithDefaultDialOptions(WithPrivateIP())")
		assert.Equal(t, "alice", cfg.ConnConfig.User)
		assert.Equal(t, "secret", cfg.ConnConfig.Password)
	})

	t.Run("cloud sql on Cloud Run with IAM auth and private_ip=true", func(t *testing.T) {
		t.Setenv("K_SERVICE", "my-run-service")
		parsed, cfg := parse(t, "postgres:///mydb?private_ip=true")
		useIAM, opts, err := configureCloudSQLPool(ctx, cfg, parsed, instance, func(context.Context) (string, error) {
			return "run-sa@my-proj.iam.gserviceaccount.com", nil
		})
		require.NoError(t, err)
		assert.True(t, useIAM)
		assert.Len(t, opts, 3, "expected WithLazyRefresh, WithDefaultDialOptions(WithPrivateIP()), and WithIAMAuthN")
		assert.Equal(t, "run-sa@my-proj.iam", cfg.ConnConfig.User)
		assert.Equal(t, "", cfg.ConnConfig.Password)
	})

	t.Run("cloud sql with standard user and password keeps password auth", func(t *testing.T) {
		t.Setenv("K_SERVICE", "")
		parsed, cfg := parse(t, "postgres://alice:secret@localhost:5432/mydb")
		called := false
		useIAM, opts, err := configureCloudSQLPool(ctx, cfg, parsed, instance, func(context.Context) (string, error) {
			called = true
			return "sa@proj.iam.gserviceaccount.com", nil
		})
		require.NoError(t, err)
		assert.False(t, useIAM)
		assert.Empty(t, opts)
		assert.False(t, called)
		assert.Nil(t, cfg.ConnConfig.TLSConfig)
		assert.Equal(t, "localhost", cfg.ConnConfig.Host)
		assert.Equal(t, "alice", cfg.ConnConfig.User)
		assert.Equal(t, "secret", cfg.ConnConfig.Password)
	})

	t.Run("cloud sql without user and password resolves service account for IAM auth", func(t *testing.T) {
		t.Setenv("K_SERVICE", "my-run-service")
		for _, uri := range []string{"postgres:///mydb", "postgres://localhost:5432/mydb"} {
			parsed, cfg := parse(t, uri)
			called := false
			useIAM, opts, err := configureCloudSQLPool(ctx, cfg, parsed, instance, func(context.Context) (string, error) {
				called = true
				return "run-sa@my-proj.iam.gserviceaccount.com", nil
			})
			require.NoError(t, err)
			assert.True(t, useIAM)
			assert.Len(t, opts, 2, "expected WithLazyRefresh and WithIAMAuthN on Cloud Run")
			assert.True(t, called)
			assert.Nil(t, cfg.ConnConfig.TLSConfig)
			assert.Equal(t, "localhost", cfg.ConnConfig.Host)
			assert.Equal(t, "run-sa@my-proj.iam", cfg.ConnConfig.User)
			assert.Equal(t, "", cfg.ConnConfig.Password)
		}
	})

	t.Run("cloud sql with explicit IAM user and no password skips resolver", func(t *testing.T) {
		t.Setenv("K_SERVICE", "")
		parsed, cfg := parse(t, "postgres://explicit-sa%40my-proj.iam.gserviceaccount.com@localhost/mydb")
		called := false
		useIAM, opts, err := configureCloudSQLPool(ctx, cfg, parsed, instance, func(context.Context) (string, error) {
			called = true
			return "", nil
		})
		require.NoError(t, err)
		assert.True(t, useIAM)
		assert.Len(t, opts, 1, "expected WithIAMAuthN")
		assert.False(t, called)
		assert.Equal(t, "explicit-sa@my-proj.iam", cfg.ConnConfig.User)
		assert.Equal(t, "", cfg.ConnConfig.Password)
	})

	t.Run("cloud sql preserves explicit sslmode", func(t *testing.T) {
		parsed, cfg := parse(t, "postgres://alice:secret@localhost/mydb?sslmode=verify-full")
		_, _, err := configureCloudSQLPool(ctx, cfg, parsed, instance, nil)
		require.NoError(t, err)
		assert.NotNil(t, cfg.ConnConfig.TLSConfig)
	})

	t.Run("cloud sql with iam_auth=false disables auto IAM", func(t *testing.T) {
		t.Setenv("K_SERVICE", "")
		parsed, cfg := parse(t, "postgres://alice@localhost/mydb?iam_auth=false")
		useIAM, opts, err := configureCloudSQLPool(ctx, cfg, parsed, instance, nil)
		require.NoError(t, err)
		assert.False(t, useIAM)
		assert.Empty(t, opts)
	})

	t.Run("resolver error propagated", func(t *testing.T) {
		parsed, cfg := parse(t, "postgres:///mydb")
		sentinel := errors.New("metadata unavailable")
		_, _, err := configureCloudSQLPool(ctx, cfg, parsed, instance, func(context.Context) (string, error) {
			return "", sentinel
		})
		require.Error(t, err)
		assert.ErrorIs(t, err, sentinel)
	})
}

type fakeFilter struct {
	field  string
	op     database.QueryOperator
	values []any
}

func (f *fakeFilter) Eq(any) database.QueryFilter         { return f }
func (f *fakeFilter) Neq(any) database.QueryFilter        { return f }
func (f *fakeFilter) Like(string) database.QueryFilter    { return f }
func (f *fakeFilter) NotLike(string) database.QueryFilter { return f }
func (f *fakeFilter) Gt(any) database.QueryFilter         { return f }
func (f *fakeFilter) Gte(any) database.QueryFilter        { return f }
func (f *fakeFilter) Lt(any) database.QueryFilter         { return f }
func (f *fakeFilter) Lte(any) database.QueryFilter        { return f }
func (f *fakeFilter) In(...any) database.QueryFilter      { return f }
func (f *fakeFilter) NotIn(...any) database.QueryFilter   { return f }
func (f *fakeFilter) InSubQuery(string, database.IQuery) database.QueryFilter {
	return f
}
func (f *fakeFilter) NotInSubQuery(string, database.IQuery) database.QueryFilter {
	return f
}
func (f *fakeFilter) Between(any, any) database.QueryFilter { return f }
func (f *fakeFilter) Contains(any) database.QueryFilter     { return f }
func (f *fakeFilter) NotContains(any) database.QueryFilter  { return f }
func (f *fakeFilter) WithFlag(int) database.QueryFilter     { return f }
func (f *fakeFilter) WithNoFlag(int) database.QueryFilter   { return f }
func (f *fakeFilter) IsEmpty() database.QueryFilter         { return f }
func (f *fakeFilter) IsTrue() database.QueryFilter          { return f }
func (f *fakeFilter) IsFalse() database.QueryFilter         { return f }
func (f *fakeFilter) If(bool) database.QueryFilter          { return f }
func (f *fakeFilter) IsActive() bool                        { return true }
func (f *fakeFilter) GetField() string                      { return f.field }
func (f *fakeFilter) GetOperator() database.QueryOperator   { return f.op }
func (f *fakeFilter) GetValues() []any                      { return f.values }
func (f *fakeFilter) GetStringValue(int) string             { return "" }
func (f *fakeFilter) GetSubQuery() database.IQuery          { return nil }
func (f *fakeFilter) GetSubQueryField() string              { return "" }
