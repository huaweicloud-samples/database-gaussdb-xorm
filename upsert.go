package gaussdbxorm

import (
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"strings"
	"xorm.io/xorm"
	"xorm.io/xorm/schemas"
)

// UpsertModels merges a homogeneous struct slice using an actual unconditional
// unique key. It owns one transaction; it neither calls model hooks nor fills
// generated IDs. Callers supply timestamps and choose update columns explicitly.
// Other unique conflicts fail and roll back the whole batch; no automatic retry.
func UpsertModels(ctx context.Context, e *xorm.Engine, table string, rows any, uniqueBy, update []string) (int64, error) {
	v := reflect.ValueOf(rows)
	if v.Kind() == reflect.Ptr && !v.IsNil() {
		v = v.Elem()
	}
	if !v.IsValid() || v.Kind() != reflect.Slice {
		return 0, fmt.Errorf("struct slice required")
	}
	if v.Len() == 0 {
		return 0, nil
	}
	if e == nil {
		return 0, fmt.Errorf("engine required")
	}
	beans := make([]any, v.Len())
	var modelType reflect.Type
	for i := 0; i < v.Len(); i++ {
		r := v.Index(i)
		if r.Kind() == reflect.Ptr {
			if r.IsNil() {
				return 0, fmt.Errorf("nil row")
			}
			r = r.Elem()
		}
		if r.Kind() != reflect.Struct || !r.CanAddr() {
			return 0, fmt.Errorf("addressable homogeneous struct slice required")
		}
		if i == 0 {
			modelType = r.Type()
		} else if r.Type() != modelType {
			return 0, fmt.Errorf("homogeneous struct slice required")
		}
		beans[i] = r.Addr().Interface()
	}
	info, err := e.TableInfo(beans[0])
	if err != nil {
		return 0, err
	}
	if len(uniqueBy) == 0 {
		return 0, fmt.Errorf("explicit uniqueBy required")
	}
	keys := map[string]bool{}
	updates := map[string]bool{}
	for _, name := range uniqueBy {
		if keys[name] || info.GetColumn(name) == nil {
			return 0, fmt.Errorf("invalid uniqueBy column %q", name)
		}
		keys[name] = true
	}
	for _, name := range update {
		if updates[name] || keys[name] || info.GetColumn(name) == nil {
			return 0, fmt.Errorf("invalid update column %q", name)
		}
		updates[name] = true
	}
	cols := []*schemas.Column{}
	for _, col := range info.Columns() {
		if col.MapType == schemas.ONLYFROMDB {
			if keys[col.Name] || updates[col.Name] {
				return 0, fmt.Errorf("read-only column selected")
			}
			continue
		}
		if col.IsCreated || col.IsUpdated || col.IsVersion {
			return 0, fmt.Errorf("upsert requires explicit fields without automatic timestamp/version hooks")
		}
		if col.IsAutoIncrement {
			zero := 0
			for _, bean := range beans {
				r, err := col.ValueOf(bean)
				if err != nil {
					return 0, err
				}
				if r == nil {
					return 0, fmt.Errorf("missing autoincrement field")
				}
				if r.IsZero() {
					zero++
				}
			}
			if zero > 0 && zero < len(beans) {
				return 0, fmt.Errorf("split mixed generated/explicit IDs")
			}
			if zero == len(beans) {
				if keys[col.Name] || updates[col.Name] {
					return 0, fmt.Errorf("generated ID cannot be conflict/update column")
				}
				continue
			}
		}
		cols = append(cols, col)
	}
	schema, name, err := metadataName(table, e.Dialect().URI().Schema)
	if err != nil {
		return 0, err
	}
	qualified := e.Quote(schema) + "." + e.Quote(name)
	session := e.NewSession().Context(ctx)
	defer session.Close()
	if err = session.Begin(); err != nil {
		return 0, err
	}
	defer session.Rollback()
	indexes, err := session.QueryString("SELECT idx.relname,att.attname FROM pg_index ix JOIN pg_class rel ON rel.oid=ix.indrelid JOIN pg_namespace n ON n.oid=rel.relnamespace JOIN pg_class idx ON idx.oid=ix.indexrelid JOIN pg_attribute att ON att.attrelid=rel.oid AND att.attnum=ANY(ix.indkey) WHERE n.nspname=? AND rel.relname=? AND ix.indisunique AND ix.indpred IS NULL AND ix.indexprs IS NULL", schema, name)
	if err != nil {
		return 0, err
	}
	groups := map[string]map[string]bool{}
	for _, r := range indexes {
		if groups[r["relname"]] == nil {
			groups[r["relname"]] = map[string]bool{}
		}
		groups[r["relname"]][r["attname"]] = true
	}
	valid := false
	for _, fields := range groups {
		if len(fields) != len(keys) {
			continue
		}
		match := true
		for k := range keys {
			if !fields[k] {
				match = false
			}
		}
		valid = valid || match
	}
	if !valid {
		return 0, fmt.Errorf("uniqueBy must match an existing unconditional unique index")
	}
	seen := map[string]bool{}
	var affected int64
	for _, bean := range beans {
		values := map[string]any{}
		parts := []string{}
		args := []any{}
		names := []string{}
		dateMap := map[string]any{}
		for _, col := range cols {
			if col.SQLType.Name == schemas.Date {
				dn, dv, err := dateValues(info, bean)
				if err != nil {
					return 0, err
				}
				for i, n := range dn {
					dateMap[n] = dv[i]
				}
				break
			}
		}
		for _, col := range cols {
			r, err := col.ValueOf(bean)
			if err != nil {
				return 0, err
			}
			if r == nil {
				return 0, fmt.Errorf("missing model field")
			}
			value := r.Interface()
			values[col.Name] = value
			expr := ""
			if col.SQLType.Name == schemas.Date {
				values[col.Name] = dateMap[col.Name]
				expr = dateExpression(dateMap[col.Name])
			} else {
				if col.IsJSON || col.IsJSONB {
					raw, err := json.Marshal(value)
					if err != nil {
						return 0, err
					}
					value = string(raw)
				}
				copyCol := *col
				copyCol.IsAutoIncrement = false
				typ := e.Dialect().SQLType(&copyCol)
				if typ == schemas.Serial {
					typ = schemas.Integer
				}
				if typ == schemas.BigSerial {
					typ = schemas.BigInt
				}
				expr = "CAST(? AS " + typ + ")"
				args = append(args, value)
			}
			q := e.Quote(col.Name)
			names = append(names, q)
			parts = append(parts, expr+" AS "+q)
		}
		key := []any{}
		nullKey := false
		for _, n := range uniqueBy {
			value := values[n]
			if value == nil {
				nullKey = true
			}
			key = append(key, value)
		}
		encoded, err := json.Marshal(key)
		if err != nil {
			return 0, err
		}
		if !nullKey {
			if seen[string(encoded)] {
				return 0, fmt.Errorf("duplicate source key; deduplicate explicitly")
			}
			seen[string(encoded)] = true
		}
		on := []string{}
		for _, n := range uniqueBy {
			q := e.Quote(n)
			on = append(on, "t."+q+"=s."+q)
		}
		sql := "MERGE INTO " + qualified + " t USING (SELECT " + strings.Join(parts, ",") + " FROM dual) s ON " + strings.Join(on, " AND ")
		if len(update) > 0 {
			sets := []string{}
			for _, n := range update {
				q := e.Quote(n)
				sets = append(sets, q+"=s."+q)
			}
			sql += " WHEN MATCHED THEN UPDATE SET " + strings.Join(sets, ",")
		}
		refs := []string{}
		for _, n := range names {
			refs = append(refs, "s."+n)
		}
		sql += " WHEN NOT MATCHED THEN INSERT (" + strings.Join(names, ",") + ") VALUES (" + strings.Join(refs, ",") + ")"
		execArgs := append([]any{sql}, args...)
		result, err := session.Exec(execArgs...)
		if err != nil {
			return 0, err
		}
		n, err := result.RowsAffected()
		if err != nil {
			return 0, err
		}
		affected += n
	}
	if err = session.Commit(); err != nil {
		return 0, err
	}
	return affected, nil
}
