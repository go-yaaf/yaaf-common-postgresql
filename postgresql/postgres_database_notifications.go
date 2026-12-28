package postgresql

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"time"

	"github.com/go-yaaf/yaaf-common/entity"
	"github.com/go-yaaf/yaaf-common/logger"
	"github.com/jackc/pgx/v5/pgconn"
)

// NotificationPayload describes a PostgreSQL LISTEN/NOTIFY entity change event.
type NotificationPayload struct {
	Operation string        `json:"operation"`
	ID        string        `json:"id"`
	Entity    entity.Entity `json:"data"`
}

// NotificationHandler processes entity change notifications received via Subscribe.
type NotificationHandler func(np NotificationPayload)

// Subscribe subscribes to entity change notifications with auto-reconnect and keepalive.
// The listener stops when either ctx is cancelled or the database is closed via Close().
//
// Resilience features:
//   - Dedicated pooled connection held for LISTEN
//   - Exponential backoff with cryptographic jitter on errors
//   - Periodic keepalive (SELECT 1) to avoid idle reaping
//   - Context-aware shutdown
func (dbs *PostgresDatabase) Subscribe(ctx context.Context, ef entity.EntityFactory, handler NotificationHandler) error {
	if ef == nil || handler == nil {
		return fmt.Errorf("entity factory and handler must not be nil")
	}

	ctx = normalizeContext(ctx)
	if err := ctx.Err(); err != nil {
		return err
	}
	if dbs.ctx != nil {
		if err := dbs.ctx.Err(); err != nil {
			return err
		}
	}

	subCtx, subCancel := context.WithCancel(ctx)
	var stopCloseHook func() bool
	if dbs.ctx != nil {
		stopCloseHook = context.AfterFunc(dbs.ctx, subCancel)
	}
	cleanup := func() {
		if stopCloseHook != nil {
			stopCloseHook()
		}
		subCancel()
	}

	if err := dbs.ensureNotifyTrigger(subCtx, ef); err != nil {
		cleanup()
		return fmt.Errorf("failed to ensure trigger setup: %w", err)
	}

	channel := fmt.Sprintf("%s_changes", ef().TABLE())
	if !isSafeChannel(channel) {
		cleanup()
		return fmt.Errorf("unsafe channel name: %q", channel)
	}

	const (
		keepaliveEvery = 2 * time.Minute
		waitTimeout    = 2 * time.Minute
		backoffBase    = 250 * time.Millisecond
		backoffMax     = 15 * time.Second
		maxBackoffExp  = 6
	)

	go func() {
		defer cleanup()
		backoffAttempt := 0

		for {
			if subCtx.Err() != nil {
				return
			}

			pconn, err := dbs.poolDb.Acquire(subCtx)
			if err != nil {
				if subCtx.Err() != nil {
					return
				}
				logger.Error("DB LISTEN acquire failed: %v", err)
				sleepCtx(subCtx, jittered(backoffBase, backoffAttempt, maxBackoffExp, backoffMax))
				backoffAttempt++
				continue
			}

			conn := pconn.Conn()
			acquiredAt := time.Now()

			listenSQL := "LISTEN " + channel
			if _, err := conn.Exec(subCtx, listenSQL); err != nil {
				logger.Error("DB LISTEN exec failed on %s: %v", channel, err)
				pconn.Release()
				sleepCtx(subCtx, jittered(backoffBase, backoffAttempt, maxBackoffExp, backoffMax))
				backoffAttempt++
				continue
			}

			logger.Info("DB LISTEN established on channel=%s", channel)

			backoffAttempt = 0
			lastPing := time.Now()

			for {
				if subCtx.Err() != nil {
					cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 5*time.Second)
					_, _ = conn.Exec(cleanupCtx, "UNLISTEN *")
					cleanupCancel()
					pconn.Release()
					return
				}

				waitCtx, cancel := context.WithTimeout(subCtx, waitTimeout)
				notification, err := conn.WaitForNotification(waitCtx)
				cancel()

				switch {
				case err == nil && notification != nil:
					var payload NotificationPayload
					payload.Entity = ef()
					if uerr := json.Unmarshal([]byte(notification.Payload), &payload); uerr != nil {
						logger.Error("DB notify unmarshal error: %v", uerr)
						continue
					}
					func() {
						defer func() {
							if r := recover(); r != nil {
								logger.Error("panic in notification handler: %v", r)
							}
						}()
						handler(payload)
					}()

				case pgconn.Timeout(err) || errors.Is(err, context.DeadlineExceeded):
					if time.Since(lastPing) >= keepaliveEvery {
						if _, pingErr := conn.Exec(subCtx, "SELECT 1"); pingErr != nil {
							logger.Warn("DB LISTEN keepalive failed (will reconnect): %v", pingErr)
							err = pingErr
						} else {
							lastPing = time.Now()
							err = nil
						}
					} else {
						err = nil
					}
					if err == nil {
						continue
					}
				}

				if err != nil {
					pconn.Release()
					if subCtx.Err() != nil {
						return
					}
					logger.Warn("DB LISTEN loop error on %s (held %.0fs): %v",
						channel, time.Since(acquiredAt).Seconds(), err)
					sleepCtx(subCtx, jittered(backoffBase, backoffAttempt, maxBackoffExp, backoffMax))
					backoffAttempt++
					break
				}
			}
		}
	}()

	return nil
}

// isSafeChannel ensures we only interpolate valid unquoted PostgreSQL identifiers into DDL/LISTEN.
func isSafeChannel(s string) bool {
	if len(s) == 0 || len(s) > 128 {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		isLetter := (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z')
		isDigit := c >= '0' && c <= '9'
		if i == 0 {
			if !(isLetter || c == '_') {
				return false
			}
			continue
		}
		if !(isLetter || isDigit || c == '_') {
			return false
		}
	}
	return true
}

func cryptoRandIntn(max int) int {
	if max <= 0 {
		return 0
	}
	n, err := rand.Int(rand.Reader, big.NewInt(int64(max)))
	if err != nil {
		return 0
	}
	return int(n.Int64())
}

func jittered(base time.Duration, attempt, maxExp int, maxCap time.Duration) time.Duration {
	shift := attempt
	if shift < 0 {
		shift = 0
	}
	if shift > maxExp {
		shift = maxExp
	}
	d := base << shift
	if d > maxCap || d <= 0 {
		d = maxCap
	}
	// add 0–249ms jitter
	j := time.Duration(cryptoRandIntn(250)) * time.Millisecond
	return d + j
}

func sleepCtx(ctx context.Context, d time.Duration) {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
	case <-t.C:
	}
}

// ensureNotifyTrigger ensures that the notify_<tableName>_changes function and trigger exist in the database.
func (dbs *PostgresDatabase) ensureNotifyTrigger(ctx context.Context, ef entity.EntityFactory) error {
	tblName := ef().TABLE()
	if !isSafeChannel(tblName) {
		return fmt.Errorf("unsafe table name for notify trigger: %q", tblName)
	}

	ddlTemplate := `
	CREATE OR REPLACE FUNCTION public.notify_%s_changes()
	RETURNS trigger
	LANGUAGE plpgsql
	AS $function$
	BEGIN
		-- Construct the payload
		PERFORM pg_notify(
			'%s_changes',
			json_build_object(
				'operation', TG_OP,
				'id', CASE TG_OP
					WHEN 'DELETE' THEN OLD.id
					ELSE NEW.id
				END,
				'data', CASE TG_OP
					WHEN 'DELETE' THEN OLD.data
					ELSE NEW.data
				END
			)::text
		);
		IF TG_OP = 'DELETE' THEN
			RETURN OLD;
		END IF;
		RETURN NEW;
	END;
	$function$;

	DO $$
	BEGIN
		IF NOT EXISTS (
			SELECT 1 FROM pg_trigger
			WHERE tgname = '%s_changes_trigger'
		) THEN
			CREATE TRIGGER %s_changes_trigger
			AFTER INSERT OR UPDATE OR DELETE ON "%s"
			FOR EACH ROW EXECUTE FUNCTION public.notify_%s_changes();
		END IF;
	END;
	$$;
	`
	ddl := fmt.Sprintf(ddlTemplate, tblName, tblName, tblName, tblName, tblName, tblName)
	_, err := dbs.poolDb.Exec(ctx, ddl)

	return err
}
