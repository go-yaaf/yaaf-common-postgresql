// Postgresql SQL query helper to construct SQL queries
//

package postgresql

import (
	"encoding/json"
	"fmt"
	"net"
	"reflect"
	"regexp"
	"strings"
	"sync"

	"github.com/go-yaaf/yaaf-common/database"
	"github.com/go-yaaf/yaaf-common/entity"
)

var (
	cidrPattern        = regexp.MustCompile(`^((25[0-5]|2[0-4]\d|1\d\d|[1-9]?\d)\.){3}(25[0-5]|2[0-4]\d|1\d\d|[1-9]?\d)/(3[0-2]|[12]?\d)$`)
	selectAsPattern    = regexp.MustCompile(`(?i)\s+as\s+`)
	selectAliasPattern = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)
	jsonbExprPattern   = regexp.MustCompile(`^data(?:->>?'[A-Za-z0-9_.]+'|#>>?'\{[A-Za-z0-9_,]+\}')$`)
	entityFieldsCache  sync.Map // map[reflect.Type]map[string]string (immutable values)
)

// isSafeFieldName validates that a field / identifier contains only characters
// that are legal in an entity field path: letters, digits, underscore, dot
// (nested JSON path) and the array marker []. Any other character (quote,
// space, parenthesis, semicolon, comment marker, ...) indicates an attempt to
// break out of the surrounding SQL and is rejected.
//
// Field names are the one part of a query that cannot be passed as a bind
// parameter, so every place that interpolates a field name into SQL must gate
// it through this function.
func isSafeFieldName(name string) bool {
	if name == "" || len(name) > 256 {
		return false
	}
	for _, r := range name {
		if !(r == '_' || r == '.' || r == '[' || r == ']' ||
			(r >= '0' && r <= '9') || (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z')) {
			return false
		}
	}
	return true
}

// isSafeSelectExpr validates a base expression allowed in Select (plain field name or JSONB path expression).
func isSafeSelectExpr(expr string) bool {
	return isSafeFieldName(expr) || jsonbExprPattern.MatchString(expr)
}

// isSafeSelectField validates a Select projection item, optionally with an "as <alias>" clause.
func isSafeSelectField(expr string) bool {
	expr = strings.TrimSpace(expr)
	if expr == "" || len(expr) > 320 {
		return false
	}
	locs := selectAsPattern.FindAllStringIndex(expr, 2)
	switch len(locs) {
	case 0:
		return isSafeSelectExpr(expr)
	case 1:
		base := strings.TrimSpace(expr[:locs[0][0]])
		alias := strings.TrimSpace(expr[locs[0][1]:])
		return isSafeSelectExpr(base) && selectAliasPattern.MatchString(alias)
	default:
		return false
	}
}

// region Query helper Methods -----------------------------------------------------------------------------------------

// Build postgres SQL statement with sql arguments based on the query data
func (s *postgresDatabaseQuery) buildStatement(keys ...string) (SQL string, args []any) {
	return s.buildStatementWithLimit(s.limit, keys...)
}

// buildStatementWithLimit builds a SELECT statement using an explicit limit without mutating s.limit.
func (s *postgresDatabaseQuery) buildStatementWithLimit(limit int, keys ...string) (SQL string, args []any) {
	tblName := tableName(s.factory().TABLE(), keys...)

	// Build the WHERE clause
	where, args := s.buildCriteria(0, keys...)
	order := s.buildOrder()
	limitClause := s.buildLimitWith(limit)

	SQL = fmt.Sprintf(`SELECT id, data FROM "%s" %s %s %s`, tblName, where, order, limitClause)
	return SQL, args
}

// buildDeleteStatement builds a PostgreSQL-valid DELETE statement, using a ctid subquery when a LIMIT is set.
func (s *postgresDatabaseQuery) buildDeleteStatement(keys ...string) (SQL string, args []any) {
	tblName := tableName(s.factory().TABLE(), keys...)
	where, args := s.buildCriteria(0, keys...)

	if s.limit <= 0 {
		return fmt.Sprintf(`DELETE FROM "%s" %s`, tblName, where), args
	}

	order := s.buildOrder()
	limitClause := s.buildLimitWith(s.limit)
	SQL = fmt.Sprintf(`DELETE FROM "%s" WHERE ctid IN (SELECT ctid FROM "%s" %s %s %s)`, tblName, tblName, where, order, limitClause)
	return SQL, args
}

// Build postgres SQL count statement with sql arguments based on the query data
// supported aggregations: count, sum, avg, min, max
func (s *postgresDatabaseQuery) buildCountStatement(field, function string, keys ...string) (SQL string, args []any) {
	tblName := tableName(s.factory().TABLE(), keys...)

	// Build the WHERE clause
	where, args := s.buildCriteria(0, keys...)

	aggr := "*"
	if function != "count" {
		aggr = fmt.Sprintf("(data->>'%s')::FLOAT", field)
	}
	SQL = fmt.Sprintf(`SELECT %s(%s) as aggr FROM "%s" %s`, function, aggr, tblName, where)
	return SQL, args
}

// Build postgres SQL statement with sql arguments based on the query data
func (s *postgresDatabaseQuery) buildIdStatement(keys ...string) (SQL string, args []any) {
	tblName := tableName(s.factory().TABLE(), keys...)

	// Build the WHERE clause
	where, args := s.buildCriteria(0, keys...)
	order := s.buildOrder()
	limit := s.buildLimit()

	SQL = fmt.Sprintf(`SELECT id FROM "%s" %s %s %s`, tblName, where, order, limit)
	return SQL, args
}

// Build postgres SQL WHERE clause with sql arguments based on the query data.
// Does not mutate receiver state so repeated calls (e.g., Find -> Count) produce identical predicates.
func (s *postgresDatabaseQuery) buildCriteria(startFrom int, keys ...string) (where string, args []any) {
	parts := make([]string, 0, len(s.allFilters)+len(s.anyFilters)+1)
	varIndex := 1
	if startFrom > 0 {
		varIndex = startFrom
	}

	// Evaluate range filter locally without mutating s.allFilters
	if len(s.rangeField) > 0 && (s.rangeFrom != 0 || s.rangeTo != 0) {
		rangeFilter := database.F(s.rangeField).Between(s.rangeFrom, s.rangeTo)
		part, partArgs := s.buildFilter(rangeFilter, varIndex, keys...)
		if len(part) > 0 {
			parts = append(parts, part)
			if len(partArgs) > 0 {
				args = append(args, partArgs...)
				varIndex += len(partArgs)
			}
		}
	}

	// Initialize match all (AND) conditions
	for _, list := range s.allFilters {
		for _, fq := range list {
			part, partArgs := s.buildFilter(fq, varIndex, keys...)
			if len(part) > 0 {
				parts = append(parts, part)
				if len(partArgs) > 0 {
					args = append(args, partArgs...)
					varIndex += len(partArgs)
				}
			}
		}
	}

	// Initialize match any (OR) conditions
	for _, list := range s.anyFilters {
		orParts := make([]string, 0, len(list))
		for _, fq := range list {
			part, partArgs := s.buildFilter(fq, varIndex, keys...)
			if len(part) > 0 {
				orParts = append(orParts, part)
				if len(partArgs) > 0 {
					args = append(args, partArgs...)
					varIndex += len(partArgs)
				}
			}
		}

		if len(orParts) > 0 {
			orConditions := fmt.Sprintf("(%s)", strings.Join(orParts, " OR "))
			parts = append(parts, orConditions)
		}
	}

	if len(parts) > 0 {
		where = fmt.Sprintf("WHERE %s", strings.Join(parts, " AND "))
	}

	return where, args
}

// Build order clause based on the query data
func (s *postgresDatabaseQuery) buildOrder() string {
	l := len(s.ascOrders) + len(s.descOrders)
	if l == 0 {
		return ""
	}

	fields := make([]string, 0, l)
	for _, field := range s.ascOrders {
		fields = append(fields, fmt.Sprintf(" %s ASC", s.getCastField(field, database.Eq)))
	}

	for _, field := range s.descOrders {
		fields = append(fields, fmt.Sprintf(" %s DESC", s.getCastField(field, database.Eq)))
	}

	return fmt.Sprintf("ORDER BY %s", strings.Join(fields, " , "))
}

// Build limit clause for pagination
func (s *postgresDatabaseQuery) buildLimit() string {
	return s.buildLimitWith(s.limit)
}

func (s *postgresDatabaseQuery) buildLimitWith(limit int) string {
	if limit <= 0 {
		return ""
	}
	if s.page < 2 {
		return fmt.Sprintf(`LIMIT %d`, limit)
	}
	offset := (s.page - 1) * limit
	return fmt.Sprintf(`LIMIT %d OFFSET %d`, limit, offset)
}

// Build query filter
func (s *postgresDatabaseQuery) buildFilter(qf database.QueryFilter, varIndex int, keys ...string) (sqlPart string, args []any) {
	// handle IN sub-query
	if qf.GetOperator() == database.InSQ {
		return s.buildSubQueryFilter(qf, varIndex, true, keys...)
	}

	// handle NOT IN sub-query
	if qf.GetOperator() == database.NotInSQ {
		return s.buildSubQueryFilter(qf, varIndex, false, keys...)
	}

	values := qf.GetValues()

	// Ignore empty values for operators Empty | True | False
	if len(values) == 0 {
		if qf.GetOperator() != database.Empty &&
			qf.GetOperator() != database.True &&
			qf.GetOperator() != database.False {
			return "", nil
		}
	}

	// Determine the field name and extract operator
	rawFieldName := qf.GetField()
	fieldName := rawFieldName
	if fieldName != "id" {
		fieldName = s.getCastField(fieldName, qf.GetOperator())
	}

	// Handle JSONB array LIKE/NOT LIKE
	if (qf.GetOperator() == database.Like || qf.GetOperator() == database.NotLike) && strings.Contains(rawFieldName, "[]") {
		return s.buildFilterArrayLike(rawFieldName, qf, varIndex)
	}

	switch qf.GetOperator() {
	case database.Eq:
		return fmt.Sprintf("(%s = $%d)", fieldName, varIndex), values[:1]
	case database.Neq:
		return fmt.Sprintf("(%s != $%d)", fieldName, varIndex), values[:1]
	case database.Gt:
		return fmt.Sprintf("(%s > $%d)", fieldName, varIndex), values[:1]
	case database.Gte:
		return fmt.Sprintf("(%s >= $%d)", fieldName, varIndex), values[:1]
	case database.Lt:
		return fmt.Sprintf("(%s < $%d)", fieldName, varIndex), values[:1]
	case database.Lte:
		return fmt.Sprintf("(%s <= $%d)", fieldName, varIndex), values[:1]
	case database.Like:
		return s.buildFilterLike(fieldName, qf, varIndex)
	case database.NotLike:
		return s.buildFilterNotLike(fieldName, qf, varIndex)
	case database.In:
		return s.buildFilterIn(fieldName, qf, varIndex)
	case database.NotIn:
		return s.buildFilterNotIn(fieldName, qf, varIndex)
	case database.Between:
		if len(values) < 2 {
			return "", nil
		}
		return fmt.Sprintf("(%s BETWEEN $%d AND $%d)", fieldName, varIndex, varIndex+1), values[:2]
	case database.Contains:
		if jsonArr, jErr := json.Marshal(values); jErr == nil {
			return fmt.Sprintf("(%s @> $%d::jsonb)", fieldName, varIndex), []any{string(jsonArr)}
		}
		return "", nil
	case database.NotContains:
		if jsonArr, jErr := json.Marshal(values); jErr == nil {
			return fmt.Sprintf("(NOT %s @> $%d::jsonb)", fieldName, varIndex), []any{string(jsonArr)}
		}
		return "", nil
	case database.Empty:
		return fmt.Sprintf("((%s = '') IS NOT FALSE)", fieldName), nil
	case database.True:
		return fmt.Sprintf("((%s) IS TRUE)", fieldName), nil
	case database.False:
		return fmt.Sprintf("((%s) IS FALSE)", fieldName), nil
	case database.WithFlag:
		return fmt.Sprintf("(%s & $%d = $%d)", fieldName, varIndex, varIndex), values[:1]
	case database.WithNoFlag:
		return fmt.Sprintf("(%s & $%d <> $%d)", fieldName, varIndex, varIndex), values[:1]
	default:
		return fmt.Sprintf("(%s = $%d)", fieldName, varIndex), values[:1]
	}
}

func (s *postgresDatabaseQuery) buildSubQueryFilter(qf database.QueryFilter, varIndex int, in bool, keys ...string) (sqlPart string, args []any) {
	fieldName := qf.GetField()
	if fieldName != "id" {
		fieldName = s.getCastField(fieldName, qf.GetOperator())
	}

	subQuery, ok := qf.GetSubQuery().(*postgresDatabaseQuery)
	if !ok {
		return "", nil
	}

	tblName := tableName(subQuery.factory().TABLE(), keys...)
	if !isSafeTableName(tblName) {
		return "", nil
	}

	where, subQueryArgs := subQuery.buildCriteria(varIndex, keys...)
	sqField := qf.GetSubQueryField()
	if sqField != "id" {
		if !isSafeFieldName(sqField) {
			return "", nil
		}
		sqField = fmt.Sprintf("data->>'%s'", sqField)
	}

	operator := "NOT IN"
	if in {
		operator = "IN"
	}

	SQL := fmt.Sprintf(`SELECT %s FROM "%s" %s`, sqField, tblName, where)
	return fmt.Sprintf("(%s %s (%s))", fieldName, operator, SQL), subQueryArgs
}

func (s *postgresDatabaseQuery) buildFilterArrayLike(fieldName string, qf database.QueryFilter, varIndex int) (sqlPart string, args []any) {
	values := qf.GetValues()
	args = make([]any, 0, len(values))
	parts := make([]string, 0, len(values))

	// fieldName is like "simCards[].ip"
	pathParts := strings.Split(fieldName, "[]")
	if len(pathParts) < 2 {
		return "", nil
	}
	arrayField := pathParts[0]
	innerField := strings.TrimPrefix(pathParts[1], ".")

	// Both parts are interpolated as identifiers - reject anything unsafe.
	if !isSafeFieldName(arrayField) || !isSafeFieldName(innerField) {
		return "", nil
	}

	exists := "EXISTS"
	if qf.GetOperator() == database.NotLike {
		exists = "NOT EXISTS"
	}

	for _, value := range values {
		str := parseWildcards(fmt.Sprintf("%v", value))
		parts = append(parts, fmt.Sprintf("(%s (SELECT 1 FROM jsonb_array_elements(data->'%s') AS elem WHERE lower(elem->>'%s') LIKE lower($%d)))", exists, arrayField, innerField, varIndex))
		args = append(args, str)
		varIndex++
	}
	sqlPart = fmt.Sprintf("(%s)", strings.Join(parts, " OR "))
	return sqlPart, args
}

// Build LIKE query filter
func (s *postgresDatabaseQuery) buildFilterLike(fieldName string, qf database.QueryFilter, varIndex int) (sqlPart string, args []any) {
	values := qf.GetValues()
	args = make([]any, 0, len(values))
	parts := make([]string, 0, len(values))

	for _, value := range values {
		str := parseWildcards(fmt.Sprintf("%v", value))
		parts = append(parts, fmt.Sprintf("(lower(%s) LIKE lower($%d))", fieldName, varIndex))
		args = append(args, str)
		varIndex++
	}
	sqlPart = fmt.Sprintf("(%s)", strings.Join(parts, " OR "))
	return sqlPart, args
}

// Build NOT LIKE query filter
func (s *postgresDatabaseQuery) buildFilterNotLike(fieldName string, qf database.QueryFilter, varIndex int) (sqlPart string, args []any) {
	values := qf.GetValues()
	args = make([]any, 0, len(values))
	parts := make([]string, 0, len(values))

	for _, value := range values {
		str := parseWildcards(fmt.Sprintf("%v", value))
		parts = append(parts, fmt.Sprintf("(lower(%s) NOT LIKE lower($%d))", fieldName, varIndex))
		args = append(args, str)
		varIndex++
	}
	sqlPart = fmt.Sprintf("(%s)", strings.Join(parts, " OR "))
	return sqlPart, args
}

// Handle special characters: * %
func parseWildcards(value string) string {
	if strings.Contains(value, "*") {
		return strings.ReplaceAll(value, "*", "%")
	}
	if strings.Contains(value, "%") {
		return value
	}
	return fmt.Sprintf("%%%s%%", value)
}

// Build IN query filter
func (s *postgresDatabaseQuery) buildFilterIn(fieldName string, qf database.QueryFilter, varIndex int) (sqlPart string, args []any) {
	values := qf.GetValues()
	list := make([]any, 0, len(values))

	for _, val := range values {
		if val != nil && reflect.TypeOf(val).Kind() == reflect.Slice {
			items := s.convertAnyArray(val)
			list = append(list, items...)
		} else {
			list = append(list, val)
		}
	}

	// Special case for CIDR (bound as a parameter to prevent SQL injection).
	if isValidCIDRPattern(list) {
		str := fmt.Sprintf("%v", list[0])
		if _, _, err := net.ParseCIDR(str); err == nil {
			return fmt.Sprintf("((%s)::inet <<= $%d::cidr)", fieldName, varIndex), []any{str}
		}
	}
	return fmt.Sprintf("(%s = ANY($%d))", fieldName, varIndex), []any{list}
}

// Check if the provided parameter is CIDR
func isValidCIDRPattern(list []any) bool {
	if len(list) != 1 {
		return false
	}
	str := fmt.Sprintf("%v", list[0])
	return cidrPattern.MatchString(str)
}

// Build NOT IN query filter
func (s *postgresDatabaseQuery) buildFilterNotIn(fieldName string, qf database.QueryFilter, varIndex int) (sqlPart string, args []any) {
	values := qf.GetValues()
	list := make([]any, 0, len(values))

	for _, val := range values {
		if val != nil && reflect.TypeOf(val).Kind() == reflect.Slice {
			items := s.convertAnyArray(val)
			list = append(list, items...)
		} else {
			list = append(list, val)
		}
	}
	return fmt.Sprintf("NOT (%s = ANY ($%d))", fieldName, varIndex), []any{list}
}

// Build the cast
func (s *postgresDatabaseQuery) getCastField(fieldName string, operator database.QueryOperator) (result string) {
	// Defense-in-depth: a field name cannot be a bind parameter, so it is
	// interpolated into the SQL. Never allow an unsafe identifier through -
	// fall back to a constant literal that can neither match nor break out of
	// the statement (an always-false predicate / constant ORDER BY term).
	if !isSafeFieldName(fieldName) {
		return "'__invalid_field__'"
	}

	// Check if field's name is in map of "data" fields;
	// if it is not, treat it as a native column name to support native indexes.
	fieldTypeAsString, ok := s.fieldNameToType[fieldName]
	if !ok {
		return fieldName
	}

	// Convert to Postgres JSONB query
	if operator == database.Contains || operator == database.NotContains {
		if strings.Contains(fieldName, ".") {
			fields := strings.ReplaceAll(fieldName, ".", ",")
			return fmt.Sprintf("(data#>'{%s}')", fields)
		}
		return fmt.Sprintf("(data->'%s')", fieldName)
	}

	dataField := fmt.Sprintf("data->>'%s'", fieldName)
	if strings.Contains(fieldName, ".") {
		fields := strings.ReplaceAll(fieldName, ".", ",")
		dataField = fmt.Sprintf("data#>>'{%s}'", fields)
	}

	switch fieldTypeAsString {
	case "byte", "uint8":
		return fmt.Sprintf("(%s)::SMALLINT", dataField)
	case "int", "uint", "int32", "int64", "entity.Timestamp":
		return fmt.Sprintf("(%s)::BIGINT", dataField)
	case "float32", "float64":
		return fmt.Sprintf("(%s)::FLOAT", dataField)
	case "bool":
		return fmt.Sprintf("(%s)::BOOLEAN", dataField)
	default:
		return dataField
	}
}

// endregion

func (s *postgresDatabaseQuery) convertAnyArray(value any) (result []any) {
	switch v := value.(type) {
	case []any:
		result = make([]any, 0, len(v))
		result = append(result, v...)
	case []int:
		result = make([]any, 0, len(v))
		for _, item := range v {
			result = append(result, item)
		}
	case []uint:
		result = make([]any, 0, len(v))
		for _, item := range v {
			result = append(result, item)
		}
	case []int32:
		result = make([]any, 0, len(v))
		for _, item := range v {
			result = append(result, item)
		}
	case []int64:
		result = make([]any, 0, len(v))
		for _, item := range v {
			result = append(result, item)
		}
	case []uint32:
		result = make([]any, 0, len(v))
		for _, item := range v {
			result = append(result, item)
		}
	case []uint64:
		result = make([]any, 0, len(v))
		for _, item := range v {
			result = append(result, item)
		}
	case []string:
		result = make([]any, 0, len(v))
		for _, item := range v {
			result = append(result, item)
		}
	case []float32:
		result = make([]any, 0, len(v))
		for _, item := range v {
			result = append(result, item)
		}
	case []float64:
		result = make([]any, 0, len(v))
		for _, item := range v {
			result = append(result, item)
		}
	case []bool:
		result = make([]any, 0, len(v))
		for _, item := range v {
			result = append(result, item)
		}
	default:
		result = append(result, value)
	}
	return result
}

func entityFieldsToTypesMap(ef entity.EntityFactory) map[string]string {
	if ef == nil {
		return map[string]string{}
	}
	v := ef()
	if v == nil {
		return map[string]string{}
	}
	typ := reflect.TypeOf(v)
	if cached, ok := entityFieldsCache.Load(typ); ok {
		return cached.(map[string]string)
	}

	fieldsMap := make(map[string]string)
	visited := make(map[reflect.Type]bool)
	extractFields(fieldsMap, typ, "", visited)
	entityFieldsCache.Store(typ, fieldsMap)
	return fieldsMap
}

func extractFields(fieldsMap map[string]string, t reflect.Type, prefix string, visited map[reflect.Type]bool) {
	if t.Kind() == reflect.Ptr {
		t = t.Elem()
	}
	if t.Kind() != reflect.Struct || visited[t] {
		return
	}
	visited[t] = true
	defer delete(visited, t)

	for i := 0; i < t.NumField(); i++ {
		field := t.Field(i)
		ft := field.Type

		// Skip unexported non-embedded fields (encoding/json ignores them).
		if !field.IsExported() && !field.Anonymous {
			continue
		}

		// Handle embedded structs and embedded pointers to structs without prefixing field name.
		if field.Anonymous {
			if ft.Kind() == reflect.Struct {
				extractFields(fieldsMap, ft, prefix, visited)
				continue
			}
			if ft.Kind() == reflect.Ptr && ft.Elem().Kind() == reflect.Struct {
				extractFields(fieldsMap, ft.Elem(), prefix, visited)
				continue
			}
		}

		// Parse json tag name, stripping options like ",omitempty".
		tagName, _, _ := strings.Cut(field.Tag.Get("json"), ",")
		if tagName == "-" {
			continue
		}
		if tagName == "" {
			tagName = field.Name
		}

		// Compose name with prefix
		fieldName := tagName
		if prefix != "" {
			fieldName = prefix + "." + tagName
		}

		fieldsMap[fieldName] = ft.String()

		// Recursively handle struct fields
		switch ft.Kind() {
		case reflect.Struct:
			extractFields(fieldsMap, ft, fieldName, visited)
		case reflect.Ptr:
			if ft.Elem().Kind() == reflect.Struct {
				extractFields(fieldsMap, ft.Elem(), fieldName, visited)
			}
		case reflect.Slice, reflect.Array:
			elem := ft.Elem()
			if elem.Kind() == reflect.Struct {
				extractFields(fieldsMap, elem, fieldName+"[]", visited)
			} else if elem.Kind() == reflect.Ptr && elem.Elem().Kind() == reflect.Struct {
				extractFields(fieldsMap, elem.Elem(), fieldName+"[]", visited)
			}
		}
	}
}
