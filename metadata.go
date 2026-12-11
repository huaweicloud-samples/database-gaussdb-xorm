// Portions Copyright 2015 The Xorm Authors. BSD-3-Clause; see THIRD_PARTY_LICENSES.md.
package gaussdbxorm

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"xorm.io/xorm/core"
	"xorm.io/xorm/schemas"
)

func (db *gaussDialect) GetColumns(queryer core.Queryer, ctx context.Context, tableName string) ([]string, map[string]*schemas.Column, error) {
	schema, tableName, err := metadataName(tableName, db.URI().Schema)
	if err != nil {
		return nil, nil, err
	}
	args := []any{tableName}
	s := `SELECT column_name, column_default, is_nullable, data_type, character_maximum_length,
    numeric_precision, numeric_scale, description,
    COALESCE(bool_or(p.contype = 'p'), false) AS primarykey,
    COALESCE(bool_or(p.contype = 'u'), false) AS uniquekey
	FROM pg_attribute f
    JOIN pg_class c ON c.oid = f.attrelid JOIN pg_type t ON t.oid = f.atttypid
    LEFT JOIN pg_attrdef d ON d.adrelid = c.oid AND d.adnum = f.attnum
    LEFT JOIN pg_description de ON f.attrelid=de.objoid AND f.attnum=de.objsubid
    LEFT JOIN pg_namespace n ON n.oid = c.relnamespace
    LEFT JOIN pg_constraint p ON p.conrelid = c.oid AND f.attnum = ANY (p.conkey)
    LEFT JOIN pg_class AS g ON p.confrelid = g.oid
    LEFT JOIN INFORMATION_SCHEMA.COLUMNS s ON s.column_name=f.attname AND c.relname=s.table_name AND n.nspname = s.table_schema
	WHERE n.nspname = s.table_schema AND c.relkind = 'r' AND c.relname = $1%s AND f.attnum > 0
	GROUP BY s.column_name, s.column_default, s.is_nullable, s.data_type, s.character_maximum_length,
    s.numeric_precision, s.numeric_scale, de.description, f.attnum
	ORDER BY f.attnum;`

	if schema != "" {
		s = fmt.Sprintf(s, " AND s.table_schema = $2")
		args = append(args, schema)
	} else {
		s = fmt.Sprintf(s, "")
	}

	rows, err := queryer.QueryContext(ctx, s, args...)
	if err != nil {
		return nil, nil, err
	}
	defer rows.Close()

	cols := make(map[string]*schemas.Column)
	colSeq := make([]string, 0)

	for rows.Next() {
		col := new(schemas.Column)
		col.Indexes = make(map[string]int)

		var colName, isNullable, dataType string
		var maxLenStr, numericPrecisionStr, numericScaleStr, colDefault, description *string
		var isPK, isUnique bool
		err = rows.Scan(&colName, &colDefault, &isNullable, &dataType, &maxLenStr,
			&numericPrecisionStr, &numericScaleStr, &description, &isPK, &isUnique)
		if err != nil {
			return nil, nil, err
		}

		var maxLen int64
		if maxLenStr != nil {
			maxLen, err = strconv.ParseInt(*maxLenStr, 10, 64)
			if err != nil {
				return nil, nil, err
			}
		}

		var numericPrecision, numericScale int64
		if numericPrecisionStr != nil {
			numericPrecision, err = strconv.ParseInt(*numericPrecisionStr, 10, 64)
			if err != nil {
				return nil, nil, err
			}
		}
		if numericScaleStr != nil {
			numericScale, err = strconv.ParseInt(*numericScaleStr, 10, 64)
			if err != nil {
				return nil, nil, err
			}
		}

		if colDefault != nil && *colDefault == "unique_rowid()" { // ignore the system column added by cockroach
			continue
		}

		col.Name = colName

		if colDefault != nil {
			theDefault := *colDefault
			// cockroach has type with the default value with :::
			// and postgres with ::, we should remove them before store them
			idx := strings.Index(theDefault, ":::")
			if idx == -1 {
				idx = strings.Index(theDefault, "::")
			}
			if idx > -1 {
				theDefault = theDefault[:idx]
			}

			if strings.HasSuffix(theDefault, "+00:00'") {
				theDefault = theDefault[:len(theDefault)-7] + "'"
			}

			col.Default = theDefault
			col.DefaultIsEmpty = false
			if strings.HasPrefix(col.Default, "nextval(") {
				col.IsAutoIncrement = true
				col.Default = ""
				col.DefaultIsEmpty = true
			}
		} else {
			col.DefaultIsEmpty = true
		}

		if description != nil {
			col.Comment = *description
		}

		if isPK {
			col.IsPrimaryKey = true
		}

		col.Nullable = isNullable == "YES"

		switch strings.ToLower(dataType) {
		case "character varying", "string":
			col.SQLType = schemas.SQLType{Name: schemas.Varchar, DefaultLength: 0, DefaultLength2: 0}
		case "character":
			col.SQLType = schemas.SQLType{Name: schemas.Char, DefaultLength: 0, DefaultLength2: 0}
		case "datea":
			col.SQLType = schemas.SQLType{Name: schemas.Date}
		case "timestamp without time zone":
			col.SQLType = schemas.SQLType{Name: schemas.DateTime, DefaultLength: 0, DefaultLength2: 0}
		case "timestamp with time zone":
			col.SQLType = schemas.SQLType{Name: schemas.TimeStampz, DefaultLength: 0, DefaultLength2: 0}
		case "double precision":
			col.SQLType = schemas.SQLType{Name: schemas.Double, DefaultLength: 0, DefaultLength2: 0}
		case "boolean":
			col.SQLType = schemas.SQLType{Name: schemas.Bool, DefaultLength: 0, DefaultLength2: 0}
		case "time without time zone":
			col.SQLType = schemas.SQLType{Name: schemas.Time, DefaultLength: 0, DefaultLength2: 0}
		case "bytes":
			col.SQLType = schemas.SQLType{Name: schemas.Binary, DefaultLength: 0, DefaultLength2: 0}
		case "oid":
			col.SQLType = schemas.SQLType{Name: schemas.BigInt, DefaultLength: 0, DefaultLength2: 0}
		case "array":
			col.SQLType = schemas.SQLType{Name: schemas.Array, DefaultLength: 0, DefaultLength2: 0}
		default:
			startIdx := strings.Index(strings.ToLower(dataType), "string(")
			if startIdx != -1 && strings.HasSuffix(dataType, ")") {
				length := dataType[startIdx+8 : len(dataType)-1]
				l, _ := strconv.ParseInt(length, 10, 64)
				col.SQLType = schemas.SQLType{Name: "STRING", DefaultLength: l, DefaultLength2: 0}
			} else {
				col.SQLType = schemas.SQLType{Name: strings.ToUpper(dataType), DefaultLength: 0, DefaultLength2: 0}
			}
		}
		if _, ok := schemas.SqlTypes[col.SQLType.Name]; !ok {
			return nil, nil, fmt.Errorf("unknown colType: %s - %s", dataType, col.SQLType.Name)
		}

		col.Length = maxLen
		switch strings.ToLower(dataType) {
		case "numeric", "decimal":
			// information_schema reports numeric_precision for every numeric
			// type (smallint, integer, real, ...), not just arbitrary-precision
			// ones, so only trust it for the user-declared NUMERIC/DECIMAL(p,s)
			// case; a bare NUMERIC has a NULL precision.
			col.Length = numericPrecision
			col.Length2 = numericScale
		}

		if !col.DefaultIsEmpty {
			if col.SQLType.IsText() {
				if trimmed, ok := strings.CutSuffix(col.Default, "::character varying"); ok {
					col.Default = trimmed
				} else if !strings.HasPrefix(col.Default, "'") {
					col.Default = "'" + col.Default + "'"
				}
			} else if col.SQLType.IsTime() {
				col.Default = strings.TrimSuffix(col.Default, "::timestamp without time zone")
			}
		}
		cols[col.Name] = col
		colSeq = append(colSeq, col.Name)
	}
	if rows.Err() != nil {
		return nil, nil, rows.Err()
	}

	return colSeq, cols, nil
}
