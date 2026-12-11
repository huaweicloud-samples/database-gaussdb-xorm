package gaussdbxorm

import (
	"context"
	"fmt"
	"strings"
	"xorm.io/xorm/core"
	"xorm.io/xorm/dialects"
	"xorm.io/xorm/schemas"
)

// metadataName resolves ordinary PostgreSQL-folded and double-quoted names.
// Names are bound parameters, never interpolated into catalog queries.
func metadataName(name, fallback string) (schema, table string, err error) {
	var parts []string
	for len(name) > 0 {
		var part string
		if name[0] == '"' {
			var b strings.Builder
			i := 1
			closed := false
			for i < len(name) {
				if name[i] == '"' {
					if i+1 < len(name) && name[i+1] == '"' {
						b.WriteByte('"')
						i += 2
						continue
					}
					i++
					closed = true
					break
				}
				b.WriteByte(name[i])
				i++
			}
			if !closed {
				return "", "", fmt.Errorf("unclosed metadata identifier")
			}
			part = b.String()
			name = name[i:]
		} else {
			i := strings.IndexByte(name, '.')
			if i < 0 {
				i = len(name)
			}
			part = strings.ToLower(name[:i])
			name = name[i:]
			if !identifier.MatchString(part) {
				return "", "", fmt.Errorf("invalid metadata identifier")
			}
		}
		if part == "" || strings.ContainsRune(part, 0) {
			return "", "", fmt.Errorf("empty or invalid metadata identifier")
		}
		parts = append(parts, part)
		if name != "" {
			if name[0] != '.' || len(name) == 1 {
				return "", "", fmt.Errorf("invalid qualified metadata name")
			}
			name = name[1:]
		}
	}
	if len(parts) == 1 {
		return fallback, parts[0], nil
	}
	if len(parts) == 2 {
		return parts[0], parts[1], nil
	}
	return "", "", fmt.Errorf("metadata name must have one or two identifiers")
}

func (db *gaussDialect) IsTableExist(q core.Queryer, ctx context.Context, name string) (bool, error) {
	schema, table, err := metadataName(name, db.URI().Schema)
	if err != nil {
		return false, err
	}
	rows, err := q.QueryContext(ctx, "SELECT 1 FROM pg_tables WHERE schemaname=$1 AND tablename=$2", schema, table)
	if err != nil {
		return false, err
	}
	defer rows.Close()
	found := rows.Next()
	return found, rows.Err()
}
func (db *gaussDialect) IsColumnExist(q core.Queryer, ctx context.Context, name, column string) (bool, error) {
	schema, table, err := metadataName(name, db.URI().Schema)
	if err != nil {
		return false, err
	}
	// Column is a catalog name, not a SQL expression; preserve its case.
	rows, err := q.QueryContext(ctx, "SELECT 1 FROM information_schema.columns WHERE table_schema=$1 AND table_name=$2 AND column_name=$3", schema, table, column)
	if err != nil {
		return false, err
	}
	defer rows.Close()
	found := rows.Next()
	return found, rows.Err()
}
func (db *gaussDialect) GetIndexes(q core.Queryer, ctx context.Context, name string) (map[string]*schemas.Index, error) {
	schema, table, err := metadataName(name, db.URI().Schema)
	if err != nil {
		return nil, err
	}
	// A separate dialect avoids mutating a shared engine during concurrent calls.
	uri := *db.URI()
	uri.Schema = schema
	base := dialects.QueryDialect(schemas.POSTGRES)
	if err := base.Init(&uri); err != nil {
		return nil, err
	}
	return base.GetIndexes(q, ctx, table)
}
