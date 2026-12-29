// Postgresql object database implementations of IDatabase interface
//

package postgresql

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"time"

	"cloud.google.com/go/auth/credentials"
	"cloud.google.com/go/cloudsqlconn"
	"cloud.google.com/go/compute/metadata"
	"github.com/go-yaaf/yaaf-common/config"
	"github.com/go-yaaf/yaaf-common/database"
	"github.com/go-yaaf/yaaf-common/entity"
	"github.com/go-yaaf/yaaf-common/logger"
	"github.com/go-yaaf/yaaf-common/messaging"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// region Database store definitions -----------------------------------------------------------------------------------

// PostgresDatabase implements database.IDatabase and database.IDatastore on top of PostgreSQL JSONB tables.
type PostgresDatabase struct {
	poolDb *pgxpool.Pool
	bus    messaging.IMessageBus
	uri    string
	dialer io.Closer
	ctx    context.Context
	cancel context.CancelFunc
}

const (
	sqlInsert      = `INSERT INTO "%s" (id, data) VALUES ($1, $2)`
	sqlUpdate      = `UPDATE "%s" SET data = $2 WHERE id = $1`
	sqlUpsert      = `INSERT INTO "%s" (id, data) VALUES ($1, $2) ON CONFLICT (id) DO UPDATE SET data = $2`
	sqlDelete      = `DELETE FROM "%s" WHERE id = $1`
	sqlBulkDelete  = `DELETE FROM "%s" WHERE id = ANY($1)`
	ddlDropTable   = `DROP TABLE IF EXISTS "%s" CASCADE`
	ddlCreateTable = `CREATE TABLE IF NOT EXISTS "%s" (id character varying PRIMARY KEY NOT NULL, data jsonb NOT NULL default '{}')`
	ddlCreateIndex = `CREATE INDEX IF NOT EXISTS "%s_%s_idx" ON "%s" USING BTREE ((data->>'%s'))`
	ddlPurgeTable  = `TRUNCATE "%s" RESTART IDENTITY CASCADE`
)

// endregion

// region Factory method for Database store ----------------------------------------------------------------------------

// NewPostgresStore creates a new PostgreSQL-backed database.IDatastore.
// URI is a connection string in the format:
// postgresql://user:password@host:port/database_name?application_name=...
func NewPostgresStore(ctx context.Context, URI string) (dbs database.IDatastore, err error) {
	return createPostgresDatabase(ctx, URI)
}

// NewPostgresDatabase creates a new PostgreSQL-backed database.IDatabase.
// URI is a connection string in the format:
// postgresql://user:password@host:port/database_name?application_name=...
func NewPostgresDatabase(ctx context.Context, URI string) (dbs database.IDatabase, err error) {
	return createPostgresDatabase(ctx, URI)
}

// NewPostgresDatabaseWithMessageBus creates a new PostgreSQL-backed database.IDatabase
// that publishes entity change events to the supplied messaging.IMessageBus.
func NewPostgresDatabaseWithMessageBus(ctx context.Context, URI string, bus messaging.IMessageBus) (dbs database.IDatabase, err error) {
	var db *PostgresDatabase
	if db, err = createPostgresDatabase(ctx, URI); err != nil {
		return nil, err
	}
	db.bus = bus
	return db, nil
}

func createPostgresDatabase(ctx context.Context, dbUri string) (dbs *PostgresDatabase, err error) {
	ctx = normalizeContext(ctx)
	if err = ctx.Err(); err != nil {
		return nil, err
	}

	var (
		parsed   parsedConnection
		poolCfg  *pgxpool.Config
		poolConn *pgxpool.Pool
		dialer   io.Closer
	)

	// Ensure driver name and parse URI parameters
	if parsed, err = parseConnectionString(dbUri); err != nil {
		return nil, err
	}

	if poolCfg, err = pgxpool.ParseConfig(parsed.connStr); err != nil {
		return nil, err
	}

	poolCfg.MaxConns = int32(config.Get().MaxDbConnections())

	poolCfg.AfterConnect = func(ctx context.Context, conn *pgx.Conn) error {
		logger.Debug("new client db connection established.")
		return nil
	}

	poolCfg.BeforeClose = func(conn *pgx.Conn) {
		logger.Debug("client db connection closed.")
	}

	// If a Cloud SQL instance connection name is configured, dial via cloudsqlconn.
	dbConnName := config.Get().RdsInstanceName()
	useIAM, dialerOpts, err := configureCloudSQLPool(ctx, poolCfg, parsed, dbConnName, defaultResolveIAMServiceAccountEmail)
	if err != nil {
		return nil, err
	}
	if dbConnName != "" {
		if useIAM || parsed.privateIP {
			logger.Info("connecting to Cloud SQL instance %s (iam_auth=%t, private_ip=%t, user=%s)", dbConnName, useIAM, parsed.privateIP, poolCfg.ConnConfig.User)
		}
		d, dialErr := cloudsqlconn.NewDialer(ctx, dialerOpts...)
		if dialErr != nil {
			return nil, dialErr
		}
		dialer = d

		poolCfg.ConnConfig.DialFunc = func(dialCtx context.Context, _ string, _ string) (net.Conn, error) {
			return d.Dial(dialCtx, dbConnName)
		}
	}

	if poolConn, err = pgxpool.NewWithConfig(ctx, poolCfg); err != nil {
		if dialer != nil {
			_ = dialer.Close()
		}
		return nil, err
	}

	if err = poolConn.Ping(ctx); err != nil {
		poolConn.Close()
		if dialer != nil {
			_ = dialer.Close()
		}
		return nil, err
	}

	// Decouple lifecycle context from startup ctx so a short startup timeout
	// does not cancel future Subscribe listeners.
	dbCtx, dbCancel := context.WithCancel(context.Background())
	dbs = &PostgresDatabase{
		poolDb: poolConn,
		uri:    dbUri,
		dialer: dialer,
		ctx:    dbCtx,
		cancel: dbCancel,
	}
	return dbs, nil
}

// quoteLibpqValue quotes a libpq keyword/value connection string value so special
// characters (spaces, quotes, backslashes) cannot inject additional parameters.
func quoteLibpqValue(v string) string {
	var b strings.Builder
	b.Grow(len(v) + 2)
	b.WriteByte('\'')
	for i := 0; i < len(v); i++ {
		c := v[i]
		if c == '\\' || c == '\'' {
			b.WriteByte('\\')
		}
		b.WriteByte(c)
	}
	b.WriteByte('\'')
	return b.String()
}

type parsedConnection struct {
	driver             string
	connStr            string
	user               string
	password           string
	hasExplicitSSLMode bool
	iamAuth            *bool
	privateIP          bool
}

const cloudSQLIAMScope = "https://www.googleapis.com/auth/sqlservice.login"

// formatCloudSQLIAMUser converts a GCP service account email into the PostgreSQL
// IAM database username format by stripping the ".gserviceaccount.com" suffix.
// Non-service-account emails (such as user emails) are returned trimmed as-is.
func formatCloudSQLIAMUser(email string) string {
	return strings.TrimSuffix(strings.TrimSpace(email), ".gserviceaccount.com")
}

// shouldUseIAMAuth determines whether to enable cloudsqlconn.WithIAMAuthN().
// When iam_auth is not explicitly specified, IAM auth is enabled automatically
// for Cloud SQL connections that omit a password, preserving standard user/password login.
func shouldUseIAMAuth(parsed parsedConnection, dbConnName string) (bool, error) {
	if parsed.iamAuth != nil {
		if *parsed.iamAuth && dbConnName == "" {
			return false, fmt.Errorf("iam_auth=true requires RDS_INSTANCE_NAME to be configured")
		}
		return *parsed.iamAuth, nil
	}
	return dbConnName != "" && parsed.password == "", nil
}

// defaultResolveIAMServiceAccountEmail resolves the active GCP service account email
// from Application Default Credentials JSON (if present) or the Cloud Run / GCE metadata server.
func defaultResolveIAMServiceAccountEmail(ctx context.Context) (string, error) {
	creds, err := credentials.DetectDefault(&credentials.DetectOptions{
		Scopes: []string{cloudSQLIAMScope},
	})
	if err == nil && creds != nil && len(creds.JSON()) > 0 {
		var key struct {
			ClientEmail string `json:"client_email"`
		}
		if uErr := json.Unmarshal(creds.JSON(), &key); uErr == nil && strings.TrimSpace(key.ClientEmail) != "" {
			return strings.TrimSpace(key.ClientEmail), nil
		}
	}

	if metadata.OnGCEWithContext(ctx) {
		email, mErr := metadata.EmailWithContext(ctx, "default")
		if mErr != nil {
			return "", fmt.Errorf("failed to retrieve service account email from metadata server: %w", mErr)
		}
		email = strings.TrimSpace(email)
		if email != "" {
			return email, nil
		}
	}

	return "", fmt.Errorf("could not determine GCP service account for Cloud SQL IAM auth; run with an attached service account or specify an IAM username in the database URI")
}

// configureCloudSQLPool updates poolCfg and builds cloudsqlconn dialer options when
// connecting through the Cloud SQL Go Connector. For direct PostgreSQL connections
// (dbConnName == ""), poolCfg is left untouched.
func configureCloudSQLPool(
	ctx context.Context,
	poolCfg *pgxpool.Config,
	parsed parsedConnection,
	dbConnName string,
	resolveEmail func(context.Context) (string, error),
) (useIAM bool, dialerOpts []cloudsqlconn.Option, err error) {
	useIAM, err = shouldUseIAMAuth(parsed, dbConnName)
	if err != nil {
		return false, nil, err
	}
	if parsed.privateIP && dbConnName == "" {
		return false, nil, fmt.Errorf("private_ip=true requires RDS_INSTANCE_NAME to be configured")
	}
	if dbConnName == "" {
		return false, nil, nil
	}

	// cloudsqlconn wraps connections in TLS 1.3/mTLS itself; disable pgx's second
	// SSL handshake unless the caller explicitly requested an sslmode in the URI.
	if !parsed.hasExplicitSSLMode {
		poolCfg.ConnConfig.TLSConfig = nil
		poolCfg.ConnConfig.Fallbacks = nil
	}

	// Mirror cloudsqlconn/postgres/pgxv5 so URIs without a host (e.g. postgres:///mydb) work cleanly.
	poolCfg.ConnConfig.Host = "localhost"

	// Cloud Run throttles CPU outside requests, so lazy refresh avoids background refresh stalls.
	if os.Getenv("K_SERVICE") != "" {
		dialerOpts = append(dialerOpts, cloudsqlconn.WithLazyRefresh())
	}

	if parsed.privateIP {
		dialerOpts = append(dialerOpts, cloudsqlconn.WithDefaultDialOptions(cloudsqlconn.WithPrivateIP()))
	}

	if useIAM {
		dialerOpts = append(dialerOpts, cloudsqlconn.WithIAMAuthN())

		// Use parsed.user (not poolCfg.ConnConfig.User, which pgx defaults to the OS user).
		iamUser := strings.TrimSpace(parsed.user)
		if iamUser == "" {
			if resolveEmail == nil {
				return false, nil, fmt.Errorf("IAM service account resolver is nil")
			}
			email, rErr := resolveEmail(ctx)
			if rErr != nil {
				return false, nil, fmt.Errorf("failed to resolve IAM database user: %w", rErr)
			}
			iamUser = email
		}
		iamUser = formatCloudSQLIAMUser(iamUser)
		if iamUser == "" {
			return false, nil, fmt.Errorf("resolved IAM database user is empty")
		}
		poolCfg.ConnConfig.User = iamUser
		poolCfg.ConnConfig.Password = ""
	}

	return useIAM, dialerOpts, nil
}

// parseConnectionString converts a URI-style connection string to a libpq key=value string
// along with metadata used for Cloud SQL and IAM authentication selection.
func parseConnectionString(dbUri string) (parsedConnection, error) {
	uri, err := url.Parse(strings.TrimSpace(dbUri))
	if err != nil {
		// Unwrap *url.Error so the raw URI (which may contain credentials) is never echoed.
		var urlErr *url.Error
		if errors.As(err, &urlErr) {
			return parsedConnection{}, fmt.Errorf("database URI parsing failed: %w", urlErr.Err)
		}
		return parsedConnection{}, fmt.Errorf("database URI parsing failed")
	}

	var usr, pwd string
	if uri.User != nil {
		usr = uri.User.Username()
		pwd, _ = uri.User.Password()
	}

	driver := strings.ToLower(uri.Scheme)
	if driver == "postgresql" {
		driver = "postgres"
	}

	if driver != "postgres" {
		return parsedConnection{}, fmt.Errorf("schema for postgresql database must be: postgres")
	}

	dbName := strings.TrimPrefix(uri.Path, "/")

	// Set default values
	host := uri.Host
	port := "5432"
	if strings.Contains(uri.Host, ":") {
		host, port, err = net.SplitHostPort(uri.Host)
		if err != nil {
			// uri.Redacted() masks the password in the URI.
			return parsedConnection{}, fmt.Errorf("URI %s host:port parsing failed: %w", uri.Redacted(), err)
		}
	}

	// Get the app name
	params := uri.Query()
	appName := params.Get("application_name")
	if appName == "" {
		appName = params.Get("ApplicationName")
	}

	// Parse optional iam_auth query flag
	var iamAuth *bool
	if v := params.Get("iam_auth"); v != "" {
		b, pErr := strconv.ParseBool(v)
		if pErr != nil {
			return parsedConnection{}, fmt.Errorf("invalid iam_auth parameter %q: %w", v, pErr)
		}
		iamAuth = &b
	}

	// Parse optional private_ip query flag for Cloud SQL VPC Private IP dialing
	privateIP := false
	if v := params.Get("private_ip"); v != "" {
		b, pErr := strconv.ParseBool(v)
		if pErr != nil {
			return parsedConnection{}, fmt.Errorf("invalid private_ip parameter %q: %w", v, pErr)
		}
		privateIP = b
	}

	// Honor the sslmode provided in the URI; default to a secure mode.
	// TLS must NOT be silently disabled - that would send credentials and data
	// in plaintext and expose the connection to MITM attacks.
	sslMode := "require"
	hasExplicitSSLMode := false
	if v := params.Get("sslmode"); v != "" {
		sslMode = v
		hasExplicitSSLMode = true
	}

	// If application_name parameter is not provided, fall back to the executable name.
	if len(appName) == 0 && len(os.Args) > 0 {
		appName = filepath.Base(os.Args[0])
	}

	connStr := fmt.Sprintf(
		"host=%s port=%s dbname=%s user=%s password=%s sslmode=%s application_name=%s",
		quoteLibpqValue(host),
		quoteLibpqValue(port),
		quoteLibpqValue(dbName),
		quoteLibpqValue(usr),
		quoteLibpqValue(pwd),
		quoteLibpqValue(sslMode),
		quoteLibpqValue(appName),
	)

	return parsedConnection{
		driver:             "pgx",
		connStr:            connStr,
		user:               usr,
		password:           pwd,
		hasExplicitSSLMode: hasExplicitSSLMode,
		iamAuth:            iamAuth,
		privateIP:          privateIP,
	}, nil
}

// convertConnectionString converts a URI-style connection string to a libpq key=value string.
// URI format: postgres://user:password@host:port/database_name
// Returns: driver name, connection string, error.
func convertConnectionString(dbUri string) (driver string, connStr string, err error) {
	parsed, err := parseConnectionString(dbUri)
	if err != nil {
		return "", "", err
	}
	return parsed.driver, parsed.connStr, nil
}

// normalizeContext returns ctx if non-nil, otherwise context.Background().
func normalizeContext(ctx context.Context) context.Context {
	if ctx == nil {
		return context.Background()
	}
	return ctx
}

// Ping tests database connectivity with up to retries attempts (capped at 10)
// separated by intervalInSeconds seconds (capped at 60).
func (dbs *PostgresDatabase) Ping(ctx context.Context, retries uint, intervalInSeconds uint) error {
	ctx = normalizeContext(ctx)
	if err := ctx.Err(); err != nil {
		return err
	}
	if dbs.poolDb == nil {
		return fmt.Errorf("database pool is not initialized")
	}

	if retries > 10 {
		retries = 10
	}

	if intervalInSeconds > 60 {
		intervalInSeconds = 60
	}

	var lastErr error
	for try := 1; try <= int(retries); try++ {
		err := dbs.poolDb.Ping(ctx)
		if err == nil {
			return nil
		}
		lastErr = err
		if ctxErr := ctx.Err(); ctxErr != nil {
			return ctxErr
		}

		// In case of failure, sleep and try again after intervalInSeconds
		logger.Debug("ping to database failed try %d of %d", try, retries)

		if try < int(retries) && intervalInSeconds > 0 {
			duration := time.Second * time.Duration(intervalInSeconds)
			timer := time.NewTimer(duration)
			select {
			case <-ctx.Done():
				timer.Stop()
				return ctx.Err()
			case <-timer.C:
			}
		}
	}
	if lastErr != nil {
		return fmt.Errorf("could not establish database connection: %w", lastErr)
	}
	return fmt.Errorf("could not establish database connection")
}

// Close cancels background listeners, closes the connection pool, and closes any Cloud SQL dialer.
func (dbs *PostgresDatabase) Close() error {
	if dbs.cancel != nil {
		dbs.cancel()
	}
	if dbs.poolDb != nil {
		dbs.poolDb.Close()
	}
	if dbs.dialer != nil {
		return dbs.dialer.Close()
	}
	return nil
}

// CloneDatabase returns a new database.IDatabase instance sharing the same URI and message bus.
func (dbs *PostgresDatabase) CloneDatabase() (database.IDatabase, error) {
	return NewPostgresDatabaseWithMessageBus(context.Background(), dbs.uri, dbs.bus)
}

// CloneDatastore returns a new database.IDatastore instance sharing the same URI.
func (dbs *PostgresDatabase) CloneDatastore() (database.IDatastore, error) {
	return NewPostgresStore(context.Background(), dbs.uri)
}

// isSafeTableName validates that a table identifier contains only letters, digits,
// underscore, dot, and hyphen, is non-empty, <= 256 bytes, and contains no SQL comment markers.
func isSafeTableName(name string) bool {
	if name == "" || len(name) > 256 || strings.Contains(name, "--") {
		return false
	}
	for _, r := range name {
		if !(r == '_' || r == '.' || r == '-' ||
			(r >= '0' && r <= '9') || (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z')) {
			return false
		}
	}
	return true
}

// randomTempTableName returns a collision-resistant PostgreSQL temporary table name.
func randomTempTableName() (string, error) {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", fmt.Errorf("failed to generate temp table name: %w", err)
	}
	return "ch_" + hex.EncodeToString(b[:]), nil
}

// Resolve table name from entity class name and shard keys.
func tableName(table string, keys ...string) (tblName string) {
	tblName = table

	// If the {key} exists, replace it with keys
	if strings.Contains(tblName, "{key}") {
		if len(keys) == 0 {
			idx := strings.Index(tblName, "{key}")
			if idx == 0 {
				return ""
			}
			prefix := tblName[:idx-1]
			prefix = strings.TrimSuffix(prefix, "_")
			prefix = strings.TrimSuffix(prefix, "-")
			return prefix
		}
		return strings.ReplaceAll(table, "{key}", keys[0])
	}

	// For any other use case, remove placeholders
	if strings.Contains(tblName, "-{") {
		idx := strings.Index(tblName, "-{")
		return tblName[:idx]
	}

	// If keys are not provided, remove placeholders
	if len(keys) == 0 {
		if idx := strings.Index(tblName, "{"); idx >= 0 {
			if idx == 0 {
				return ""
			}
			return tblName[:idx-1]
		}
		return tblName
	}
	return tblName
}

// endregion

// region Database basic CRUD methods ----------------------------------------------------------------------------------

// Get retrieves a single entity by ID.
func (dbs *PostgresDatabase) Get(ctx context.Context, factory entity.EntityFactory, entityID string, keys ...string) (result entity.Entity, err error) {
	ctx = normalizeContext(ctx)

	if entityID == "" {
		return nil, fmt.Errorf("empty entity id passed to Get operation")
	}

	result = factory()
	tblName := tableName(result.TABLE(), keys...)
	if !isSafeTableName(tblName) {
		return nil, fmt.Errorf("invalid table name: %q", tblName)
	}

	SQL := fmt.Sprintf(`SELECT id, data FROM "%s" WHERE id = $1`, tblName)

	rows, err := dbs.poolDb.Query(ctx, SQL, entityID)
	if err != nil {
		return nil, err
	}
	// Connection is released to pool only after rows is closed.
	defer rows.Close()

	if !rows.Next() {
		if err = rows.Err(); err != nil {
			return nil, err
		}
		return nil, fmt.Errorf("no row fetched for id: %s", entityID)
	}

	jsonDoc := entity.JsonDoc{}
	if err = rows.Scan(&jsonDoc.Id, &jsonDoc.Data); err != nil {
		return nil, err
	}

	if err = entity.Unmarshal([]byte(jsonDoc.Data), &result); err != nil {
		return nil, err
	}

	return result, nil
}

// Exists checks whether an entity exists by ID.
func (dbs *PostgresDatabase) Exists(ctx context.Context, factory entity.EntityFactory, entityID string, keys ...string) (result bool, err error) {
	ctx = normalizeContext(ctx)

	tblName := tableName(factory().TABLE(), keys...)
	if !isSafeTableName(tblName) {
		return false, fmt.Errorf("invalid table name: %q", tblName)
	}

	SQL := fmt.Sprintf(`SELECT id FROM "%s" WHERE id = $1`, tblName)

	rows, err := dbs.poolDb.Query(ctx, SQL, entityID)
	if err != nil {
		return false, err
	}
	defer rows.Close()

	result = rows.Next()
	if err = rows.Err(); err != nil {
		return false, err
	}
	return result, nil
}

// List retrieves multiple entities by their IDs.
func (dbs *PostgresDatabase) List(ctx context.Context, factory entity.EntityFactory, entityIDs []string, keys ...string) (list []entity.Entity, err error) {
	ctx = normalizeContext(ctx)

	list = make([]entity.Entity, 0, len(entityIDs))

	// For empty list of ids, return empty list
	if len(entityIDs) == 0 {
		return list, nil
	}

	table := tableName(factory().TABLE(), keys...)
	if !isSafeTableName(table) {
		return nil, fmt.Errorf("invalid table name: %q", table)
	}

	SQL := fmt.Sprintf(`SELECT id, data FROM "%s" WHERE id = ANY($1)`, table)
	rows, err := dbs.poolDb.Query(ctx, SQL, entityIDs)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	for rows.Next() {
		jsonDoc := entity.JsonDoc{}
		if err = rows.Scan(&jsonDoc.Id, &jsonDoc.Data); err != nil {
			return nil, err
		}
		ent := factory()
		if err = entity.Unmarshal([]byte(jsonDoc.Data), &ent); err != nil {
			return nil, fmt.Errorf("failed to unmarshal entity %s: %w", jsonDoc.Id, err)
		}
		list = append(list, ent)
	}
	if err = rows.Err(); err != nil {
		return nil, err
	}
	return list, nil
}

// Insert inserts a new entity into the database.
func (dbs *PostgresDatabase) Insert(ctx context.Context, ent entity.Entity) (added entity.Entity, err error) {
	ctx = normalizeContext(ctx)

	tblName := tableName(ent.TABLE(), ent.KEY())
	if !isSafeTableName(tblName) {
		return nil, fmt.Errorf("invalid table name: %q", tblName)
	}

	SQL := fmt.Sprintf(sqlInsert, tblName)
	data, err := entity.Marshal(ent)
	if err != nil {
		return nil, err
	}

	result, err := dbs.poolDb.Exec(ctx, SQL, ent.ID(), data)
	if err != nil {
		return nil, err
	}
	if result.RowsAffected() == 0 {
		return nil, fmt.Errorf("no row affected when inserting new entity")
	}
	added = ent

	// Publish the change
	dbs.publishChange(ctx, entity.AddEntity, added)
	return added, nil
}

// Update modifies an existing entity in the database.
func (dbs *PostgresDatabase) Update(ctx context.Context, ent entity.Entity) (updated entity.Entity, err error) {
	ctx = normalizeContext(ctx)

	tblName := tableName(ent.TABLE(), ent.KEY())
	if !isSafeTableName(tblName) {
		return nil, fmt.Errorf("invalid table name: %q", tblName)
	}

	SQL := fmt.Sprintf(sqlUpdate, tblName)
	data, err := entity.Marshal(ent)
	if err != nil {
		return nil, err
	}

	result, err := dbs.poolDb.Exec(ctx, SQL, ent.ID(), data)
	if err != nil {
		return nil, err
	}
	if result.RowsAffected() == 0 {
		return nil, fmt.Errorf("no row affected when executing update operation")
	}
	updated = ent

	// Publish the change
	dbs.publishChange(ctx, entity.UpdateEntity, ent)
	return updated, nil
}

// Upsert updates an entity if it exists or inserts it otherwise.
func (dbs *PostgresDatabase) Upsert(ctx context.Context, ent entity.Entity) (updated entity.Entity, err error) {
	ctx = normalizeContext(ctx)

	tblName := tableName(ent.TABLE(), ent.KEY())
	if !isSafeTableName(tblName) {
		return nil, fmt.Errorf("invalid table name: %q", tblName)
	}

	SQL := fmt.Sprintf(sqlUpsert, tblName)
	data, err := entity.Marshal(ent)
	if err != nil {
		return nil, err
	}

	if _, err = dbs.poolDb.Exec(ctx, SQL, ent.ID(), data); err != nil {
		return nil, err
	}

	updated = ent

	// Publish the change
	dbs.publishChange(ctx, entity.UpdateEntity, ent)
	return updated, nil
}

// Delete removes an entity by ID and publishes a delete event when a message bus is configured.
func (dbs *PostgresDatabase) Delete(ctx context.Context, factory entity.EntityFactory, entityID string, keys ...string) (err error) {
	ctx = normalizeContext(ctx)

	ent := factory()
	tblName := tableName(ent.TABLE(), keys...)
	if !isSafeTableName(tblName) {
		return fmt.Errorf("invalid table name: %q", tblName)
	}

	// Get entity
	deleted, err := dbs.Get(ctx, factory, entityID, keys...)
	if err != nil {
		return err
	}

	SQL := fmt.Sprintf(sqlDelete, tblName)
	if _, err = dbs.poolDb.Exec(ctx, SQL, entityID); err != nil {
		return err
	}

	// Publish the change
	dbs.publishChange(ctx, entity.DeleteEntity, deleted)
	return nil
}

// endregion

// region Database bulk CRUD methods -----------------------------------------------------------------------------------

// BulkInsert inserts multiple entities in a single statement (all must belong to the same table).
func (dbs *PostgresDatabase) BulkInsert(ctx context.Context, entities []entity.Entity) (affected int64, err error) {
	ctx = normalizeContext(ctx)

	if len(entities) == 0 {
		return 0, nil
	}

	table := tableName(entities[0].TABLE(), entities[0].KEY())
	if !isSafeTableName(table) {
		return 0, fmt.Errorf("invalid table name: %q", table)
	}

	valueStrings := make([]string, 0, len(entities))
	valueArgs := make([]any, 0, len(entities)*2)
	for i, ent := range entities {
		valueStrings = append(valueStrings, fmt.Sprintf("($%d, $%d)", i*2+1, i*2+2))
		valueArgs = append(valueArgs, ent.ID())
		bytes, mErr := entity.Marshal(ent)
		if mErr != nil {
			return 0, fmt.Errorf("failed to marshal entity %s: %w", ent.ID(), mErr)
		}
		valueArgs = append(valueArgs, string(bytes))
	}
	SQL := fmt.Sprintf(`INSERT INTO "%s" (id, data) VALUES %s`, table, strings.Join(valueStrings, ","))

	result, err := dbs.poolDb.Exec(ctx, SQL, valueArgs...)
	if err != nil {
		return 0, err
	}
	affected = result.RowsAffected()

	// Publish the change
	for _, ent := range entities {
		dbs.publishChange(ctx, entity.AddEntity, ent)
	}
	return affected, nil
}

// BulkUpdate updates multiple entities within a single transaction.
func (dbs *PostgresDatabase) BulkUpdate(ctx context.Context, entities []entity.Entity) (affected int64, err error) {
	ctx = normalizeContext(ctx)

	if len(entities) == 0 {
		return 0, nil
	}

	tx, err := dbs.poolDb.Begin(ctx)
	if err != nil {
		return 0, err
	}
	defer func() {
		_ = tx.Rollback(context.WithoutCancel(ctx))
	}()

	// Loop over entities and update each entity within the transaction scope.
	for _, ent := range entities {
		table := tableName(ent.TABLE(), ent.KEY())
		if !isSafeTableName(table) {
			return 0, fmt.Errorf("invalid table name: %q", table)
		}
		SQL := fmt.Sprintf(sqlUpdate, table)
		data, mErr := entity.Marshal(ent)
		if mErr != nil {
			return 0, fmt.Errorf("failed to marshal entity %s: %w", ent.ID(), mErr)
		}
		if _, err = tx.Exec(ctx, SQL, ent.ID(), data); err != nil {
			return 0, err
		}
	}

	// Commit the transaction
	if err = tx.Commit(ctx); err != nil {
		return 0, err
	}
	affected = int64(len(entities))

	// Publish the changes
	for _, ent := range entities {
		dbs.publishChange(ctx, entity.UpdateEntity, ent)
	}
	return affected, nil
}

// BulkUpsert upserts multiple entities within a single transaction.
func (dbs *PostgresDatabase) BulkUpsert(ctx context.Context, entities []entity.Entity) (affected int64, err error) {
	ctx = normalizeContext(ctx)

	if len(entities) == 0 {
		return 0, nil
	}

	tx, err := dbs.poolDb.Begin(ctx)
	if err != nil {
		return 0, err
	}
	defer func() {
		_ = tx.Rollback(context.WithoutCancel(ctx))
	}()

	// Loop over entities and upsert each entity within the transaction scope.
	for _, ent := range entities {
		table := tableName(ent.TABLE(), ent.KEY())
		if !isSafeTableName(table) {
			return 0, fmt.Errorf("invalid table name: %q", table)
		}
		SQL := fmt.Sprintf(sqlUpsert, table)
		data, mErr := entity.Marshal(ent)
		if mErr != nil {
			return 0, fmt.Errorf("failed to marshal entity %s: %w", ent.ID(), mErr)
		}
		if _, err = tx.Exec(ctx, SQL, ent.ID(), data); err != nil {
			return 0, err
		}
	}

	// Commit the transaction
	if err = tx.Commit(ctx); err != nil {
		return 0, err
	}
	affected = int64(len(entities))

	// Publish the changes
	for _, ent := range entities {
		dbs.publishChange(ctx, entity.UpdateEntity, ent)
	}
	return affected, nil
}

// BulkDelete deletes multiple entities by ID in a single statement.
func (dbs *PostgresDatabase) BulkDelete(ctx context.Context, factory entity.EntityFactory, entityIDs []string, keys ...string) (affected int64, err error) {
	ctx = normalizeContext(ctx)

	if len(entityIDs) == 0 {
		return 0, nil
	}

	ent := factory()
	tblName := tableName(ent.TABLE(), keys...)
	if !isSafeTableName(tblName) {
		return 0, fmt.Errorf("invalid table name: %q", tblName)
	}

	// Get the list of deleted entities (for notification)
	deleted, err := dbs.List(ctx, factory, entityIDs, keys...)
	if err != nil {
		return 0, err
	}

	SQL := fmt.Sprintf(sqlBulkDelete, tblName)
	result, err := dbs.poolDb.Exec(ctx, SQL, entityIDs)
	if err != nil {
		return 0, err
	}

	affected = result.RowsAffected()
	if affected == 0 {
		return 0, fmt.Errorf("no row affected when executing delete operation")
	}

	// Publish the change to the cache
	for _, d := range deleted {
		dbs.publishChange(ctx, entity.DeleteEntity, d)
	}
	return affected, nil
}

// endregion

// region Database set field methods -----------------------------------------------------------------------------------

// SetField updates a single JSONB field on an entity by ID.
func (dbs *PostgresDatabase) SetField(ctx context.Context, factory entity.EntityFactory, entityID string, field string, value any, keys ...string) (err error) {
	ctx = normalizeContext(ctx)

	ent := factory()
	tblName := tableName(ent.TABLE(), keys...)
	if !isSafeTableName(tblName) {
		return fmt.Errorf("invalid table name: %q", tblName)
	}

	// Field names cannot be bind parameters, so validate as a safe identifier.
	if !isSafeFieldName(field) {
		return fmt.Errorf("invalid field name: %q", field)
	}

	// JSON-encode the value so it becomes a valid, escaped jsonb literal, then
	// pass it (and the entity id) as bind parameters - never interpolate them.
	jsonVal, jErr := json.Marshal(value)
	if jErr != nil {
		return fmt.Errorf("failed to encode field value: %w", jErr)
	}

	SQL := fmt.Sprintf(`UPDATE "%s" SET data = jsonb_set(data, '{%s}', $1::jsonb, false) WHERE id = $2`, tblName, field)

	if _, err = dbs.poolDb.Exec(ctx, SQL, string(jsonVal), entityID); err != nil {
		return err
	}

	// Get the updated entity and publish the change
	if updated, fer := dbs.Get(ctx, factory, entityID, keys...); fer == nil {
		dbs.publishChange(ctx, entity.UpdateEntity, updated)
	}
	return nil
}

// SetFields updates multiple JSONB fields on an entity by ID.
func (dbs *PostgresDatabase) SetFields(ctx context.Context, factory entity.EntityFactory, entityID string, fields map[string]any, keys ...string) (err error) {
	ctx = normalizeContext(ctx)

	for f, v := range fields {
		if er := dbs.SetField(ctx, factory, entityID, f, v, keys...); er != nil {
			return er
		}
	}
	return nil
}

// BulkSetFields updates a single field across multiple entities within a single transaction.
func (dbs *PostgresDatabase) BulkSetFields(ctx context.Context, factory entity.EntityFactory, field string, values map[string]any, keys ...string) (affected int64, err error) {
	ctx = normalizeContext(ctx)

	if len(values) == 0 {
		return 0, nil
	}

	// Field name and table name are interpolated into SQL - validate as safe identifiers.
	if !isSafeFieldName(field) {
		return 0, fmt.Errorf("invalid field name: %q", field)
	}
	ent := factory()
	tblName := tableName(ent.TABLE(), keys...)
	if !isSafeTableName(tblName) {
		return 0, fmt.Errorf("invalid table name: %q", tblName)
	}

	// Determine the type of the field
	sqlType := dbs.getSqlType(values)

	// Generate a collision-free temp table name and bind all temp-table operations to one transaction/connection.
	tmpTable, err := randomTempTableName()
	if err != nil {
		return 0, err
	}

	tx, err := dbs.poolDb.Begin(ctx)
	if err != nil {
		return 0, err
	}
	defer func() {
		_ = tx.Rollback(context.WithoutCancel(ctx))
	}()

	createTmp := fmt.Sprintf(`CREATE TEMP TABLE "%s" (id character varying PRIMARY KEY NOT NULL, val %s) ON COMMIT DROP`, tmpTable, sqlType)
	if _, err = tx.Exec(ctx, createTmp); err != nil {
		return 0, err
	}

	// Bulk insert values into the temp table
	valueStrings := make([]string, 0, len(values))
	valueArgs := make([]any, 0, len(values)*2)
	i := 0
	for id, val := range values {
		valueStrings = append(valueStrings, fmt.Sprintf("($%d, $%d)", i*2+1, i*2+2))
		valueArgs = append(valueArgs, id, val)
		i++
	}
	insertSQL := fmt.Sprintf(`INSERT INTO "%s" (id, val) VALUES %s`, tmpTable, strings.Join(valueStrings, ","))
	if _, err = tx.Exec(ctx, insertSQL, valueArgs...); err != nil {
		return 0, err
	}

	// Create bulk update statement
	updateSQL := fmt.Sprintf(`UPDATE "%s" SET data['%s'] = to_jsonb("%s".val) FROM "%s" WHERE "%s".id = "%s".id`, tblName, field, tmpTable, tmpTable, tmpTable, tblName)
	result, err := tx.Exec(ctx, updateSQL)
	if err != nil {
		return 0, err
	}

	if err = tx.Commit(ctx); err != nil {
		return 0, err
	}
	return result.RowsAffected(), nil
}

// Get the SQL type of the value
func (dbs *PostgresDatabase) getSqlType(values map[string]any) string {
	typeName := "string"
	for _, v := range values {
		typeName = fmt.Sprintf("%T", v)
		break
	}
	if strings.HasPrefix(typeName, "string") {
		return "character varying"
	}
	if strings.HasPrefix(typeName, "float") {
		return "double precision"
	}
	if strings.HasPrefix(typeName, "bool") {
		return "boolean"
	}

	// For all other types (numbers, timestamp, enums) return bigint
	return "bigint"
}

// endregion

// region Database Query methods ---------------------------------------------------------------------------------------

// Query constructs a new database.IQuery builder for the given entity factory.
func (dbs *PostgresDatabase) Query(factory entity.EntityFactory) database.IQuery {
	return &postgresDatabaseQuery{
		db:              dbs,
		factory:         factory,
		fieldNameToType: entityFieldsToTypesMap(factory),
	}
}

// AdvancedQuery is not implemented by PostgresDatabase and panics when called.
func (dbs *PostgresDatabase) AdvancedQuery(entity.EntityFactory) database.IAdvancedQuery {
	panic("PostgresDatabase: IAdvancedQuery interface is not implemented/supported ")
}

// endregion

// region Database DDL methods -----------------------------------------------------------------------------------------

// ExecuteDDL creates tables and BTREE JSONB expression indexes described by ddl (table -> field names).
func (dbs *PostgresDatabase) ExecuteDDL(ctx context.Context, ddl map[string][]string) (err error) {
	ctx = normalizeContext(ctx)
	for table, fields := range ddl {
		if !isSafeTableName(table) {
			return fmt.Errorf("invalid table name: %q", table)
		}
		SQL := fmt.Sprintf(ddlCreateTable, table)
		if _, err = dbs.poolDb.Exec(ctx, SQL); err != nil {
			logger.Error("%s error: %s", SQL, err.Error())
			return err
		}
		for _, field := range fields {
			if !isSafeFieldName(field) {
				return fmt.Errorf("invalid field name: %q", field)
			}
			SQL = fmt.Sprintf(ddlCreateIndex, table, field, table, field)
			if _, err = dbs.poolDb.Exec(ctx, SQL); err != nil {
				logger.Error("%s error: %s", SQL, err.Error())
				return err
			}
		}
	}
	return nil
}

// ExecuteSQL executes a raw SQL command using bind parameters and returns the number of affected rows.
func (dbs *PostgresDatabase) ExecuteSQL(ctx context.Context, sql string, args ...any) (int64, error) {
	ctx = normalizeContext(ctx)

	result, err := dbs.poolDb.Exec(ctx, sql, args...)
	if err != nil {
		logger.Error("%s error: %s", sql, err.Error())
		return 0, err
	}
	return result.RowsAffected(), nil
}

// ExecuteQuery executes a raw SQL query using bind parameters and returns rows as entity.Json maps.
func (dbs *PostgresDatabase) ExecuteQuery(ctx context.Context, source string, sql string, args ...any) ([]entity.Json, error) {
	ctx = normalizeContext(ctx)

	rows, err := dbs.poolDb.Query(ctx, sql, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	cols := rows.FieldDescriptions()
	result := make([]entity.Json, 0)
	for rows.Next() {
		values, vErr := rows.Values()
		if vErr != nil {
			return nil, vErr
		}
		entry := make(entity.Json, len(cols))
		for i, col := range cols {
			entry[col.Name] = values[i]
		}
		result = append(result, entry)
	}
	if err = rows.Err(); err != nil {
		return nil, err
	}

	return result, nil
}

// DropTable drops the named table and its dependent objects.
func (dbs *PostgresDatabase) DropTable(ctx context.Context, table string) (err error) {
	ctx = normalizeContext(ctx)
	if !isSafeTableName(table) {
		return fmt.Errorf("invalid table name: %q", table)
	}
	SQL := fmt.Sprintf(ddlDropTable, table)
	if _, err = dbs.poolDb.Exec(ctx, SQL); err != nil {
		logger.Error("%s error: %s", SQL, err.Error())
	}
	return err
}

// PurgeTable truncates all rows from the named table.
func (dbs *PostgresDatabase) PurgeTable(ctx context.Context, table string) (err error) {
	ctx = normalizeContext(ctx)
	if !isSafeTableName(table) {
		return fmt.Errorf("invalid table name: %q", table)
	}
	SQL := fmt.Sprintf(ddlPurgeTable, table)
	if _, err = dbs.poolDb.Exec(ctx, SQL); err != nil {
		logger.Error("%s error: %s", SQL, err.Error())
	}
	return err
}

// endregion

// region PRIVATE SECTION ----------------------------------------------------------------------------------------------

// publishChange publishes an entity change event to the configured message bus.
//
//	Topic:     ENTITY-{Table}-{Key}
//	Payload:   The entity
//	OpCode:    1=Add, 2=Update, 3=Delete
//	Addressee: The entity type name
//	SessionId: The entity ID
func (dbs *PostgresDatabase) publishChange(ctx context.Context, action entity.EntityAction, ent entity.Entity) {
	ctx = normalizeContext(ctx)

	if dbs.bus == nil || ent == nil {
		return
	}

	topic := fmt.Sprintf("%s-%s-%s", messaging.EntityMessageTopic, ent.TABLE(), ent.KEY())
	addressee := reflect.TypeOf(ent).String()
	idx := strings.LastIndex(addressee, ".")
	addressee = addressee[idx+1:]

	msg := messaging.EntityMessage{
		BaseMessage: messaging.BaseMessage{
			MsgTopic:     topic,
			MsgOpCode:    int(action),
			MsgAddressee: addressee,
			MsgSessionId: ent.ID(),
		},
		MsgPayload: ent,
	}
	if err := dbs.bus.Publish(ctx, &msg); err != nil {
		logger.Warn("error publishing change: %s", err.Error())
	}
}

// endregion

// region Datastore methods --------------------------------------------------------------------------------------------

// IndexExists is not implemented for PostgresDatabase and always returns false.
func (dbs *PostgresDatabase) IndexExists(ctx context.Context, indexName string) (exists bool) {
	return false
}

// CreateIndex is not implemented for PostgresDatabase.
func (dbs *PostgresDatabase) CreateIndex(ctx context.Context, indexName string) (name string, err error) {
	return indexName, fmt.Errorf("not implemented")
}

// CreateEntityIndex is not implemented for PostgresDatabase.
func (dbs *PostgresDatabase) CreateEntityIndex(ctx context.Context, factory entity.EntityFactory, key string) (name string, err error) {
	return key, fmt.Errorf("not implemented")
}

// ListIndices is not implemented for PostgresDatabase.
func (dbs *PostgresDatabase) ListIndices(ctx context.Context, pattern string) (map[string]int, error) {
	return nil, fmt.Errorf("not implemented")
}

// DropIndex is not implemented for PostgresDatabase.
func (dbs *PostgresDatabase) DropIndex(ctx context.Context, indexName string) (ack bool, err error) {
	return false, fmt.Errorf("not implemented")
}

// endregion
