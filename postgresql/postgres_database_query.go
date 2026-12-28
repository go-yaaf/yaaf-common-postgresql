// Postgresql database implementation of IQuery
//

package postgresql

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/go-yaaf/yaaf-common/database"
	"github.com/go-yaaf/yaaf-common/entity"
	"github.com/jackc/pgx/v5"
)

func isValidAggFunc(fn database.AggFunc) bool {
	switch fn {
	case database.COUNT, database.AVG, database.SUM, database.MIN, database.MAX:
		return true
	default:
		return false
	}
}

// region postgres query internal structure ----------------------------------------------------------------------------

type postgresDatabaseQuery struct {
	db              *PostgresDatabase                      // A reference to the underlying IDatabase
	factory         entity.EntityFactory                   // The entity factory method
	allFilters      [][]database.QueryFilter               // List of lists of AND filters
	anyFilters      [][]database.QueryFilter               // List of lists of OR filters
	ascOrders       []string                               // List of fields for ASC order
	descOrders      []string                               // List of fields for DESC order
	callbacks       []func(in entity.Entity) entity.Entity // List of entity transformation callback functions
	page            int                                    // Page number (for pagination)
	limit           int                                    // Page size: how many results in a page (for pagination)
	rangeField      string                                 // Field name for range filter (must be timestamp field)
	rangeFrom       entity.Timestamp                       // Start timestamp for range filter
	rangeTo         entity.Timestamp                       // End timestamp for range filter
	fieldNameToType map[string]string                      // Holds map of Entity's field names to their types
}

// endregion

// region Query Construction Methods -----------------------------------------------------------------------------------

// Apply adds a callback to apply on each result entity in the query.
func (s *postgresDatabaseQuery) Apply(cb func(in entity.Entity) entity.Entity) database.IQuery {
	if cb != nil {
		s.callbacks = append(s.callbacks, cb)
	}
	return s
}

// Filter adds a single field filter.
func (s *postgresDatabaseQuery) Filter(filter database.QueryFilter) database.IQuery {
	if filter != nil && filter.IsActive() {
		s.allFilters = append(s.allFilters, []database.QueryFilter{filter})
	}
	return s
}

// Range adds a time frame filter on a specific time field.
func (s *postgresDatabaseQuery) Range(field string, from entity.Timestamp, to entity.Timestamp) database.IQuery {
	s.rangeField = field
	s.rangeFrom = from
	s.rangeTo = to
	return s
}

// MatchAll adds a list of filters, all of which must be satisfied (AND).
func (s *postgresDatabaseQuery) MatchAll(filters ...database.QueryFilter) database.IQuery {
	list := make([]database.QueryFilter, 0, len(filters))
	for _, filter := range filters {
		if filter != nil && filter.IsActive() {
			list = append(list, filter)
		}
	}
	if len(list) > 0 {
		s.allFilters = append(s.allFilters, list)
	}
	return s
}

// MatchAny adds a list of filters, any of which must be satisfied (OR).
func (s *postgresDatabaseQuery) MatchAny(filters ...database.QueryFilter) database.IQuery {
	list := make([]database.QueryFilter, 0, len(filters))
	for _, filter := range filters {
		if filter != nil && filter.IsActive() {
			list = append(list, filter)
		}
	}
	if len(list) > 0 {
		s.anyFilters = append(s.anyFilters, list)
	}
	return s
}

// Sort adds a sort order by field in the form: field_name / field_name+ (ASC) or field_name- (DESC).
func (s *postgresDatabaseQuery) Sort(sort string) database.IQuery {
	if sort == "" {
		return s
	}

	if trimmed, ok := strings.CutSuffix(sort, "-"); ok {
		s.descOrders = append(s.descOrders, trimmed)
	} else if trimmed, ok := strings.CutSuffix(sort, "+"); ok {
		s.ascOrders = append(s.ascOrders, trimmed)
	} else {
		s.ascOrders = append(s.ascOrders, sort)
	}
	return s
}

// Limit sets page size limit (for pagination).
func (s *postgresDatabaseQuery) Limit(limit int) database.IQuery {
	s.limit = limit
	return s
}

// Page sets requested page number (used for pagination).
func (s *postgresDatabaseQuery) Page(page int) database.IQuery {
	s.page = page
	return s
}

// endregion

// region QueryBuilder Execution Methods -------------------------------------------------------------------------------

// List executes a query to get a list of entities by IDs (other criteria are ignored).
func (s *postgresDatabaseQuery) List(ctx context.Context, entityIDs []string, keys ...string) (out []entity.Entity, err error) {
	ctx = normalizeContext(ctx)

	result, err := s.db.List(ctx, s.factory, entityIDs, keys...)
	if err != nil {
		return make([]entity.Entity, 0), err
	}

	out = make([]entity.Entity, 0, len(result))
	for _, ent := range result {
		if transformed := s.processCallbacks(ent); transformed != nil {
			out = append(out, transformed)
		}
	}
	return out, nil
}

// Find executes the query based on the criteria, order and pagination.
// Each fetched entity is transformed via the query callback chain.
func (s *postgresDatabaseQuery) Find(ctx context.Context, keys ...string) (out []entity.Entity, total int64, err error) {
	ctx = normalizeContext(ctx)

	out = make([]entity.Entity, 0)
	tblName := tableName(s.factory().TABLE(), keys...)
	if !isSafeTableName(tblName) {
		return out, 0, fmt.Errorf("invalid table name: %q", tblName)
	}

	sqlState, args := s.buildStatement(keys...)

	rows, err := s.db.poolDb.Query(ctx, sqlState, args...)
	if err != nil {
		return out, 0, err
	}
	defer rows.Close()

	for rows.Next() {
		jsonDoc := entity.JsonDoc{}
		if err = rows.Scan(&jsonDoc.Id, &jsonDoc.Data); err != nil {
			return out, 0, err
		}

		ent, uErr := s.unMarshal(&jsonDoc, nil)
		if uErr != nil {
			return make([]entity.Entity, 0), 0, uErr
		}

		if transformed := s.processCallbacks(ent); transformed != nil {
			out = append(out, transformed)
		}
	}
	if err = rows.Err(); err != nil {
		return out, 0, err
	}

	// Get the rows count
	total, err = s.Count(ctx, keys...)
	return out, total, err
}

// Select executes the query and retrieves specific fields as entity.Json maps.
func (s *postgresDatabaseQuery) Select(ctx context.Context, fields ...string) ([]entity.Json, error) {
	ctx = normalizeContext(ctx)

	tblName := tableName(s.factory().TABLE())
	if !isSafeTableName(tblName) {
		return nil, fmt.Errorf("invalid table name: %q", tblName)
	}

	// Build the WHERE clause
	where, args := s.buildCriteria(0)
	order := s.buildOrder()
	limit := s.buildLimit()

	SQL := fmt.Sprintf(`SELECT id FROM "%s" %s %s %s`, tblName, where, order, limit)

	if len(fields) > 0 {
		fieldArr := make([]string, 0, len(fields))
		for i, field := range fields {
			if !isSafeSelectField(field) {
				return nil, fmt.Errorf("invalid select field: %q", field)
			}
			if selectAsPattern.MatchString(field) {
				fieldArr = append(fieldArr, field)
			} else {
				fieldArr = append(fieldArr, fmt.Sprintf("%s as field%d", field, i))
			}
		}
		selectFields := strings.Join(fieldArr, ",")
		SQL = fmt.Sprintf(`SELECT %s FROM "%s" %s %s %s`, selectFields, tblName, where, order, limit)
	}

	rows, err := s.db.poolDb.Query(ctx, SQL, args...)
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

// Count returns only the count of rows matching the query criteria.
func (s *postgresDatabaseQuery) Count(ctx context.Context, keys ...string) (total int64, err error) {
	ctx = normalizeContext(ctx)

	tblName := tableName(s.factory().TABLE(), keys...)
	if !isSafeTableName(tblName) {
		return 0, fmt.Errorf("invalid table name: %q", tblName)
	}

	SQL, args := s.buildCountStatement("", "count", keys...)

	rows, err := s.db.poolDb.Query(ctx, SQL, args...)
	if err != nil {
		return 0, err
	}
	defer rows.Close()

	if rows.Next() {
		if err = rows.Scan(&total); err != nil {
			return 0, err
		}
	}
	if err = rows.Err(); err != nil {
		return 0, err
	}
	return total, nil
}

// Aggregation executes an aggregation function (count, avg, sum, min, max) on field.
func (s *postgresDatabaseQuery) Aggregation(ctx context.Context, field string, function database.AggFunc, keys ...string) (value float64, err error) {
	ctx = normalizeContext(ctx)

	if !isValidAggFunc(function) {
		return 0, fmt.Errorf("function %s not supported", function)
	}
	if !isSafeFieldName(field) {
		return 0, fmt.Errorf("invalid field name: %q", field)
	}
	tblName := tableName(s.factory().TABLE(), keys...)
	if !isSafeTableName(tblName) {
		return 0, fmt.Errorf("invalid table name: %q", tblName)
	}

	SQL, args := s.buildCountStatement(field, string(function), keys...)

	rows, err := s.db.poolDb.Query(ctx, SQL, args...)
	if err != nil {
		return 0, err
	}
	defer rows.Close()

	if rows.Next() {
		var valPtr *float64
		if err = rows.Scan(&valPtr); err != nil {
			return 0, err
		}
		if valPtr != nil {
			value = *valPtr
		}
	}
	if err = rows.Err(); err != nil {
		return 0, err
	}
	return value, nil
}

// GroupCount executes the query grouped by field and returns the count per group.
func (s *postgresDatabaseQuery) GroupCount(ctx context.Context, field string, keys ...string) (map[any]int64, int64, error) {
	ctx = normalizeContext(ctx)

	result := make(map[any]int64)

	if !isSafeFieldName(field) {
		return result, 0, fmt.Errorf("invalid field name: %q", field)
	}

	tblName := tableName(s.factory().TABLE(), keys...)
	if !isSafeTableName(tblName) {
		return result, 0, fmt.Errorf("invalid table name: %q", tblName)
	}

	where, args := s.buildCriteria(0, keys...)
	SQL := fmt.Sprintf(`SELECT count(*) cnt , data->>'%s' grp FROM "%s" %s GROUP BY grp`, field, tblName, where)

	rows, err := s.db.poolDb.Query(ctx, SQL, args...)
	if err != nil {
		return result, 0, err
	}
	defer rows.Close()

	var count, total int64
	var group any

	for rows.Next() {
		if er := rows.Scan(&count, &group); er != nil {
			return result, total, er
		}
		str, ok := group.(string)
		if !ok {
			str = fmt.Sprintf("%v", group)
		}
		if gNum, cErr := strconv.Atoi(str); cErr != nil {
			result[group] = count
		} else {
			result[gNum] = count
		}
		total += count
	}
	if err = rows.Err(); err != nil {
		return result, total, err
	}

	return result, total, nil
}

// GroupAggregation executes the query grouped by field and returns the aggregated value per group.
// Supported functions: count, avg, sum, min, max.
func (s *postgresDatabaseQuery) GroupAggregation(ctx context.Context, field string, function database.AggFunc, keys ...string) (map[any]entity.Tuple[int64, float64], float64, error) {
	ctx = normalizeContext(ctx)

	if !isValidAggFunc(function) {
		return nil, 0, fmt.Errorf("function %s not supported", function)
	}
	if !isSafeFieldName(field) {
		return nil, 0, fmt.Errorf("invalid field name: %q", field)
	}
	tblName := tableName(s.factory().TABLE(), keys...)
	if !isSafeTableName(tblName) {
		return nil, 0, fmt.Errorf("invalid table name: %q", tblName)
	}

	result := make(map[any]entity.Tuple[int64, float64])
	var total float64

	where, args := s.buildCriteria(0, keys...)

	aggr := "*"
	if function != database.COUNT {
		aggr = fmt.Sprintf("(data->>'%s')::FLOAT", field)
	}
	SQL := fmt.Sprintf(`SELECT %s(%s) cnt , data->>'%s' grp FROM "%s" %s GROUP BY grp`, function, aggr, field, tblName, where)

	rows, err := s.db.poolDb.Query(ctx, SQL, args...)
	if err != nil {
		return result, total, err
	}
	defer rows.Close()

	var valPtr *float64
	var group any

	for rows.Next() {
		if er := rows.Scan(&valPtr, &group); er != nil {
			return result, total, er
		}
		var count float64
		if valPtr != nil {
			count = *valPtr
		}
		str, ok := group.(string)
		if !ok {
			str = fmt.Sprintf("%v", group)
		}
		if gNum, cErr := strconv.Atoi(str); cErr != nil {
			result[group] = entity.Tuple[int64, float64]{Key: int64(count), Value: count}
		} else {
			result[gNum] = entity.Tuple[int64, float64]{Key: int64(count), Value: count}
		}
		total += count
	}
	if err = rows.Err(); err != nil {
		return result, total, err
	}

	return result, total, nil
}

// Histogram returns time series data points based on timeField.
// Supported intervals: Minute, Hour, Day, Week, Month.
// Supported functions: count, avg, sum, min, max.
func (s *postgresDatabaseQuery) Histogram(ctx context.Context, field string, function database.AggFunc, timeField string, interval time.Duration, keys ...string) (map[entity.Timestamp]entity.Tuple[int64, float64], float64, error) {
	ctx = normalizeContext(ctx)

	if !isValidAggFunc(function) {
		return nil, 0, fmt.Errorf("function %s not supported", function)
	}
	if !isSafeFieldName(timeField) || (function != database.COUNT && !isSafeFieldName(field)) {
		return nil, 0, fmt.Errorf("invalid field name")
	}
	tblName := tableName(s.factory().TABLE(), keys...)
	if !isSafeTableName(tblName) {
		return nil, 0, fmt.Errorf("invalid table name: %q", tblName)
	}

	result := make(map[entity.Timestamp]entity.Tuple[int64, float64])
	where, args := s.buildCriteria(0, keys...)
	dp := s.calculateDatePart(interval)

	aggr := "*"
	if function != database.COUNT {
		aggr = fmt.Sprintf("(data->>'%s')::FLOAT", field)
	}

	SQL := fmt.Sprintf(
		`SELECT %s(%s) cnt, 
				date_trunc('%s', to_timestamp((data->>'%s')::bigint / 1000)) dp 
				FROM "%s" %s GROUP BY dp ORDER BY dp`, function, aggr, dp, timeField, tblName, where)

	rows, err := s.db.poolDb.Query(ctx, SQL, args...)
	if err != nil {
		return nil, 0, err
	}
	defer rows.Close()

	var total float64
	var valPtr *float64
	var rTime time.Time

	for rows.Next() {
		if er := rows.Scan(&valPtr, &rTime); er != nil {
			return nil, 0, er
		}
		var count float64
		if valPtr != nil {
			count = *valPtr
		}
		ts := entity.Timestamp(rTime.Unix() * 1000)
		result[ts] = entity.Tuple[int64, float64]{Key: int64(count), Value: count}
		total += count
	}
	if err = rows.Err(); err != nil {
		return nil, 0, err
	}

	return result, total, nil
}

// Histogram2D returns two-dimensional time series data points based on timeField and dim.
// Supported intervals: Minute, Hour, Day, Week, Month.
// Supported functions: count, avg, sum, min, max.
func (s *postgresDatabaseQuery) Histogram2D(ctx context.Context, field string, function database.AggFunc, dim, timeField string, interval time.Duration, keys ...string) (map[entity.Timestamp]map[any]entity.Tuple[int64, float64], float64, error) {
	ctx = normalizeContext(ctx)

	if !isValidAggFunc(function) {
		return nil, 0, fmt.Errorf("function %s not supported", function)
	}
	if !isSafeFieldName(timeField) || !isSafeFieldName(dim) || (function != database.COUNT && !isSafeFieldName(field)) {
		return nil, 0, fmt.Errorf("invalid field name")
	}
	tblName := tableName(s.factory().TABLE(), keys...)
	if !isSafeTableName(tblName) {
		return nil, 0, fmt.Errorf("invalid table name: %q", tblName)
	}

	result := make(map[entity.Timestamp]map[any]entity.Tuple[int64, float64])
	where, args := s.buildCriteria(0, keys...)
	dp := s.calculateDatePart(interval)

	aggr := "*"
	if function != database.COUNT {
		aggr = fmt.Sprintf("(data->>'%s')::FLOAT", field)
	}

	SQL := fmt.Sprintf(
		`SELECT %s(%s) cnt, (data->>'%s') dim,
				date_trunc('%s', to_timestamp((data->>'%s')::bigint / 1000)) dp 
				FROM "%s" %s GROUP BY dp, dim ORDER BY dp`, function, aggr, dim, dp, timeField, tblName, where)

	rows, err := s.db.poolDb.Query(ctx, SQL, args...)
	if err != nil {
		return nil, 0, err
	}
	defer rows.Close()

	var total float64
	var valPtr *float64
	var dimVal int
	var rTime time.Time

	for rows.Next() {
		if er := rows.Scan(&valPtr, &dimVal, &rTime); er != nil {
			return nil, 0, er
		}
		var count float64
		if valPtr != nil {
			count = *valPtr
		}
		ts := entity.Timestamp(rTime.Unix() * 1000)

		if _, ok := result[ts]; !ok {
			result[ts] = make(map[any]entity.Tuple[int64, float64])
		}
		result[ts][dimVal] = entity.Tuple[int64, float64]{Key: int64(count), Value: count}
		total += count
	}
	if err = rows.Err(); err != nil {
		return nil, 0, err
	}

	return result, total, nil
}

// FindSingle executes the query based on the where criteria and returns the first matching entity.
func (s *postgresDatabaseQuery) FindSingle(ctx context.Context, keys ...string) (ent entity.Entity, err error) {
	ctx = normalizeContext(ctx)

	tblName := tableName(s.factory().TABLE(), keys...)
	if !isSafeTableName(tblName) {
		return nil, fmt.Errorf("invalid table name: %q", tblName)
	}

	sqlState, args := s.buildStatementWithLimit(1, keys...)
	row := s.db.poolDb.QueryRow(ctx, sqlState, args...)

	jsonDoc := entity.JsonDoc{}
	if err = row.Scan(&jsonDoc.Id, &jsonDoc.Data); err != nil {
		return nil, err
	}

	if ent, err = s.unMarshal(&jsonDoc, nil); err != nil {
		return nil, err
	}
	return s.processCallbacks(ent), nil
}

// GetMap executes the query and returns the results as a map of id -> entity.Entity.
func (s *postgresDatabaseQuery) GetMap(ctx context.Context, keys ...string) (out map[string]entity.Entity, err error) {
	ctx = normalizeContext(ctx)

	out = make(map[string]entity.Entity)
	tblName := tableName(s.factory().TABLE(), keys...)
	if !isSafeTableName(tblName) {
		return out, fmt.Errorf("invalid table name: %q", tblName)
	}

	SQL, args := s.buildStatement(keys...)

	var rows pgx.Rows
	if rows, err = s.db.poolDb.Query(ctx, SQL, args...); err != nil {
		return out, err
	}
	defer rows.Close()

	for rows.Next() {
		jsonDoc := entity.JsonDoc{}
		if err = rows.Scan(&jsonDoc.Id, &jsonDoc.Data); err != nil {
			return nil, err
		}
		ent, uErr := s.unMarshal(&jsonDoc, nil)
		if uErr != nil {
			return nil, uErr
		}
		if transformed := s.processCallbacks(ent); transformed != nil {
			out[transformed.ID()] = transformed
		}
	}
	if err = rows.Err(); err != nil {
		return nil, err
	}

	return out, nil
}

// GetIDs executes the query and returns the IDs of matching entities.
func (s *postgresDatabaseQuery) GetIDs(ctx context.Context, keys ...string) (out []string, err error) {
	ctx = normalizeContext(ctx)

	out = make([]string, 0)
	tblName := tableName(s.factory().TABLE(), keys...)
	if !isSafeTableName(tblName) {
		return out, fmt.Errorf("invalid table name: %q", tblName)
	}

	SQL, args := s.buildIdStatement(keys...)

	var rows pgx.Rows
	if rows, err = s.db.poolDb.Query(ctx, SQL, args...); err != nil {
		return out, err
	}
	defer rows.Close()

	for rows.Next() {
		var id string
		if er := rows.Scan(&id); er != nil {
			return out, er
		}
		out = append(out, id)
	}
	if err = rows.Err(); err != nil {
		return out, err
	}

	return out, nil
}

// Delete removes entities matching the query criteria.
func (s *postgresDatabaseQuery) Delete(ctx context.Context, keys ...string) (total int64, err error) {
	ctx = normalizeContext(ctx)

	tblName := tableName(s.factory().TABLE(), keys...)
	if !isSafeTableName(tblName) {
		return 0, fmt.Errorf("invalid table name: %q", tblName)
	}

	SQL, args := s.buildDeleteStatement(keys...)

	res, ser := s.db.poolDb.Exec(ctx, SQL, args...)
	if ser != nil {
		return 0, ser
	}
	return res.RowsAffected(), nil
}

// SetField updates a single field on all documents matching the criteria.
func (s *postgresDatabaseQuery) SetField(ctx context.Context, field string, value any, keys ...string) (total int64, err error) {
	ctx = normalizeContext(ctx)
	return s.SetFields(ctx, map[string]any{field: value}, keys...)
}

// SetFields updates multiple fields on all documents matching the criteria.
func (s *postgresDatabaseQuery) SetFields(ctx context.Context, fields map[string]any, keys ...string) (total int64, err error) {
	ctx = normalizeContext(ctx)

	if len(fields) == 0 {
		return 0, nil
	}

	ent := s.factory()
	tblName := tableName(ent.TABLE(), keys...)
	if !isSafeTableName(tblName) {
		return 0, fmt.Errorf("invalid table name: %q", tblName)
	}

	// Build a jsonb_build_object('field1', $1, 'field2', $2, ...) with every
	// value passed as a bind parameter. Field names cannot be parameterized so
	// they are validated as safe identifiers to prevent SQL injection.
	allArgs := make([]any, 0, len(fields))
	pairs := make([]string, 0, len(fields))
	i := 1
	for f, v := range fields {
		if !isSafeFieldName(f) {
			return 0, fmt.Errorf("invalid field name: %q", f)
		}

		if _, ok := v.(int); ok {
			pairs = append(pairs, fmt.Sprintf("'%s', $%d::int", f, i))
		} else {
			pairs = append(pairs, fmt.Sprintf("'%s', $%d", f, i))
		}

		allArgs = append(allArgs, v)
		i++
	}

	// Build the WHERE clause, continuing the bind-parameter numbering
	where, args := s.buildCriteria(i, keys...)
	allArgs = append(allArgs, args...)

	SQL := fmt.Sprintf(`UPDATE "%s" SET data = data || jsonb_build_object(%s) %s`, tblName, strings.Join(pairs, ", "), where)

	res, er := s.db.poolDb.Exec(ctx, SQL, allArgs...)
	if er != nil {
		return 0, er
	}
	return res.RowsAffected(), nil
}

// endregion

// region Query ToString Methods ---------------------------------------------------------------------------------------

// ToString returns a JSON representation of the query builder.
func (s *postgresDatabaseQuery) ToString() string {
	if bytes, err := entity.Marshal(s); err != nil {
		return err.Error()
	} else {
		return string(bytes)
	}
}

// endregion

// region Query Internal Methods ---------------------------------------------------------------------------------------

// Unmarshal database Json document to Entity
func (s *postgresDatabaseQuery) unMarshal(jsonDoc *entity.JsonDoc, errIn error) (entity.Entity, error) {
	if errIn != nil {
		return nil, errIn
	}

	ent := s.factory()
	if err := entity.Unmarshal([]byte(jsonDoc.Data), &ent); err != nil {
		return nil, err
	}
	return ent, nil
}

// Transform the entity through the chain of callbacks
func (s *postgresDatabaseQuery) processCallbacks(in entity.Entity) (out entity.Entity) {
	if len(s.callbacks) == 0 {
		return in
	}

	tmp := in
	for _, cb := range s.callbacks {
		out = cb(tmp)
		if out == nil {
			return nil
		}
		tmp = out
	}
	return out
}

// Calculate postgres specific date part from time Duration
func (s *postgresDatabaseQuery) calculateDatePart(interval time.Duration) string {
	switch interval {
	case time.Minute:
		return "minute"
	case time.Hour:
		return "hour"
	case time.Hour * 24:
		return "day"
	case time.Hour * 24 * 7:
		return "week"
	case time.Hour * 24 * 30:
		return "month"
	default:
		return "minute"
	}
}

// endregion
