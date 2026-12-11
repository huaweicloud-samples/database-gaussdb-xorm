package gaussdbxorm

import (
	"context"
	"fmt"
	"reflect"
	"strings"
	"time"
	"xorm.io/xorm"
	"xorm.io/xorm/convert"
	"xorm.io/xorm/schemas"
)

// CloneEngine opens a fresh verified engine using the supplied configuration.
// Pools, transactions, mapper customizations and caches are not shared/copied.
// XORM v1.4.3 does not expose an Engine.Clone method.
func CloneEngine(ctx context.Context, c Config) (*xorm.Engine, Environment, error) {
	return NewEngine(ctx, c)
}

// InsertWithIDs inserts an addressable slice in one transaction, using XORM's
// single-row RETURNING path for each row. IDs are never inferred from a sequence
// range or RETURNING order. On failure, original ID fields are restored. The
// caller must not retry an ambiguous commit automatically.
func InsertWithIDs(ctx context.Context, e *xorm.Engine, table string, rows any) (int64, error) {
	value := reflect.ValueOf(rows)
	if value.Kind() != reflect.Ptr || value.IsNil() || value.Elem().Kind() != reflect.Slice {
		return 0, fmt.Errorf("non-nil pointer to slice required")
	}
	slice := value.Elem()
	if slice.Len() == 0 {
		return 0, nil
	}
	beans := make([]any, slice.Len())
	ids := make([]reflect.Value, slice.Len())
	original := make([]reflect.Value, slice.Len())
	for i := 0; i < slice.Len(); i++ {
		v := slice.Index(i)
		if v.Kind() == reflect.Ptr {
			if v.IsNil() {
				return 0, fmt.Errorf("nil row at %d", i)
			}
			v = v.Elem()
		}
		if v.Kind() != reflect.Struct || !v.CanAddr() {
			return 0, fmt.Errorf("addressable struct rows required")
		}
		beans[i] = v.Addr().Interface()
		info, err := e.TableInfo(beans[i])
		if err != nil {
			return 0, err
		}
		if info.AutoIncrement == "" {
			return 0, fmt.Errorf("autoincrement model required")
		}
		id, err := info.AutoIncrColumn().ValueOf(beans[i])
		if err != nil {
			return 0, err
		}
		if id == nil || !id.CanSet() {
			return 0, fmt.Errorf("settable ID required")
		}
		ids[i] = *id
		original[i] = reflect.New(id.Type()).Elem()
		original[i].Set(*id)
	}
	success := false
	defer func() {
		if !success {
			for i := range ids {
				ids[i].Set(original[i])
			}
		}
	}()
	session := e.NewSession().Context(ctx)
	defer session.Close()
	if err := session.Begin(); err != nil {
		return 0, err
	}
	for _, bean := range beans {
		n, err := session.Table(table).Insert(bean)
		if err != nil {
			return 0, err
		}
		if n != 1 {
			return 0, fmt.Errorf("single insert affected %d rows", n)
		}
	}
	if err := session.Commit(); err != nil {
		return 0, err
	}
	success = true
	return int64(slice.Len()), nil
}

// InsertWithDates inserts one model using validated TO_DATE expressions in the
// original INSERT, including NOT NULL DATE fields, in a transaction. It handles fields tagged DATE whose Go type is
// OracleDate, time.Time or pointers to them, and retrieves generated keys.
// Native XORM Insert is unchanged; this adapter helper is the supported write
// path. Use GetWithDates for ordinary time.Time DATE reads.
func InsertWithDates(ctx context.Context, e *xorm.Engine, table string, bean any) (int64, error) {
	info, err := e.TableInfo(bean)
	if err != nil {
		return 0, err
	}
	names, values, err := dateValues(info, bean)
	if err != nil {
		return 0, err
	}
	var autoID reflect.Value
	var originalID reflect.Value
	if info.AutoIncrement != "" {
		id, err := info.AutoIncrColumn().ValueOf(bean)
		if err != nil {
			return 0, err
		}
		if id == nil || !id.CanSet() {
			return 0, fmt.Errorf("settable ID required")
		}
		autoID = *id
		originalID = reflect.New(id.Type()).Elem()
		originalID.Set(*id)
	}
	success := false
	defer func() {
		if !success && autoID.IsValid() {
			autoID.Set(originalID)
		}
	}()
	session := e.NewSession().Context(ctx)
	defer session.Close()
	if err := session.Begin(); err != nil {
		return 0, err
	}
	writer := session.Table(table).Omit(names...)
	for i, name := range names {
		writer.SetExpr(name, dateExpression(values[i]))
	}
	// XORM's expression-only INSERT falls into DEFAULT VALUES. Handle the
	// DATE-only model explicitly, retrieving the actual server-returned key.
	regular := false
	for _, col := range info.Columns() {
		if col.SQLType.Name == schemas.Date || col.MapType == schemas.ONLYFROMDB || col.IsDeleted {
			continue
		}
		if col.IsAutoIncrement {
			v, err := col.ValueOf(bean)
			if err != nil {
				return 0, err
			}
			if v != nil && v.IsZero() {
				continue
			}
		}
		regular = true
	}
	var n int64
	if regular {
		n, err = writer.Insert(bean)
	} else {
		if _, ok := bean.(xorm.BeforeInsertProcessor); ok {
			return 0, fmt.Errorf("DATE-only insert processors require an explicit application insert")
		}
		if _, ok := bean.(xorm.AfterInsertProcessor); ok {
			return 0, fmt.Errorf("DATE-only insert processors require an explicit application insert")
		}
		query := "INSERT INTO " + e.Quote(table) + " ("
		expressions := make([]string, len(names))
		quoted := make([]string, len(names))
		for i, name := range names {
			quoted[i] = e.Quote(name)
			expressions[i] = dateExpression(values[i])
		}
		query += strings.Join(quoted, ",") + ") VALUES (" + strings.Join(expressions, ",") + ")"
		if autoID.IsValid() {
			query += " RETURNING " + e.Quote(info.AutoIncrement)
			rows, queryErr := session.QueryString(query)
			err = queryErr
			if err == nil {
				if len(rows) != 1 {
					err = fmt.Errorf("DATE insert returned %d rows", len(rows))
				} else {
					err = convert.AssignValue(autoID, rows[0][info.AutoIncrement])
					n = 1
				}
			}
		} else {
			result, execErr := session.Exec(query)
			err = execErr
			if err == nil {
				n, err = result.RowsAffected()
			}
		}
	}
	if err != nil {
		return 0, err
	}
	if n != 1 {
		return 0, fmt.Errorf("single DATE insert affected %d rows", n)
	}
	if err := session.Commit(); err != nil {
		return 0, err
	}
	success = true
	return 1, nil
}
func validDate(t time.Time) error {
	year := t.UTC().Year()
	if year < 1 || year > 9999 {
		return fmt.Errorf("DATE helper supports AD years 1..9999")
	}
	return nil
}

// Values come exclusively from validated AD time.Time formatting above, never
// from user-supplied SQL/text. XORM SetExpr does not accept bound Expression.
func dateExpression(value any) string {
	if value == nil {
		return "NULL"
	}
	return "TO_DATE('" + value.(string) + "', 'YYYY-MM-DD HH24:MI:SS')"
}

// GetWithDates reads by the model's primary key, projecting DATE fields through
// an explicit ISO format. This avoids the DATEA AD suffix unsupported by native
// XORM time.Time conversion. Both OracleDate and time.Time are supported.
func GetWithDates(ctx context.Context, e *xorm.Engine, table string, key schemas.PK, bean any) (bool, error) {
	info, err := e.TableInfo(bean)
	if err != nil {
		return false, err
	}
	if len(info.PrimaryKeys) == 0 || len(key) != len(info.PrimaryKeys) {
		return false, fmt.Errorf("primary key arity mismatch")
	}
	columns := make([]string, 0, len(info.Columns()))
	dates := 0
	for _, col := range info.Columns() {
		name := e.Quote(col.Name)
		if col.SQLType.Name == schemas.Date {
			dates++
			columns = append(columns, "TO_CHAR("+name+", 'YYYY-MM-DD HH24:MI:SS') AS "+name)
		} else {
			columns = append(columns, name)
		}
	}
	if dates == 0 {
		return false, fmt.Errorf("model has no DATE fields")
	}
	session := e.NewSession().Context(ctx)
	defer session.Close()
	return session.Table(table).ID(key).Select(strings.Join(columns, ",")).Get(bean)
}

func dateValues(info *schemas.Table, bean any) ([]string, []any, error) {
	var names []string
	var values []any
	for _, col := range info.Columns() {
		if col.SQLType.Name != schemas.Date || col.MapType == schemas.ONLYFROMDB {
			continue
		}
		ptr, err := col.ValueOf(bean)
		if err != nil {
			return nil, nil, err
		}
		if ptr == nil {
			return nil, nil, fmt.Errorf("missing DATE field %s", col.Name)
		}
		v := *ptr
		for v.Kind() == reflect.Ptr {
			if v.IsNil() {
				v = reflect.Value{}
				break
			}
			v = v.Elem()
		}
		var param any
		if v.IsValid() {
			switch d := v.Interface().(type) {
			case OracleDate:
				if d.Valid {
					if err := validDate(d.Time); err != nil {
						return nil, nil, err
					}
					param = d.Time.UTC().Format("2006-01-02 15:04:05")
				}
			case time.Time:
				if !d.IsZero() {
					if err := validDate(d); err != nil {
						return nil, nil, err
					}
					param = d.UTC().Format("2006-01-02 15:04:05")
				}
			default:
				return nil, nil, fmt.Errorf("DATE field %s requires OracleDate or time.Time", col.Name)
			}
		}
		names = append(names, col.Name)
		values = append(values, param)
	}
	if len(names) == 0 {
		return nil, nil, fmt.Errorf("model has no DATE fields")
	}
	return names, values, nil
}

// UpdateWithDates updates only DATE fields by primary key. It never includes
// a distribution key in SET and preserves other model columns.
func UpdateWithDates(ctx context.Context, e *xorm.Engine, table string, key schemas.PK, bean any) (int64, error) {
	info, err := e.TableInfo(bean)
	if err != nil {
		return 0, err
	}
	if len(info.PrimaryKeys) == 0 || len(key) != len(info.PrimaryKeys) {
		return 0, fmt.Errorf("primary key arity mismatch")
	}
	names, values, err := dateValues(info, bean)
	if err != nil {
		return 0, err
	}
	for _, name := range names {
		if info.GetColumn(name).IsPrimaryKey {
			return 0, fmt.Errorf("DATE primary key updates are not supported")
		}
	}
	session := e.NewSession().Context(ctx)
	defer session.Close()
	writer := session.Table(table).ID(key).Cols(names...)
	for i, name := range names {
		writer.SetExpr(name, dateExpression(values[i]))
	}
	return writer.Update(bean)
}
