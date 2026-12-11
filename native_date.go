package gaussdbxorm

import (
	"context"
	"database/sql/driver"
	"fmt"
	"github.com/HuaweiCloudDeveloper/gaussdb-go/stdlib"
	"reflect"
	"time"
)

// NativeConnection unwraps the optional DATE reader for database/sql Conn.Raw.
// It does not transfer ownership; the caller must not close the connection.
func NativeConnection(raw any) (*stdlib.Conn, bool) {
	switch c := raw.(type) {
	case *stdlib.Conn:
		return c, true
	case *dateConn:
		return c.Conn, true
	default:
		return nil, false
	}
}

type dateConnector struct{ driver.Connector }

func (c dateConnector) Connect(ctx context.Context) (driver.Conn, error) {
	raw, err := c.Connector.Connect(ctx)
	if err != nil {
		return nil, err
	}
	conn, ok := raw.(*stdlib.Conn)
	if !ok {
		raw.Close()
		return nil, fmt.Errorf("official GaussDB connection required")
	}
	return &dateConn{conn}, nil
}

// Embedding forwards transaction, reset, validation, ping and bind contracts.
type dateConn struct{ *stdlib.Conn }

func (c *dateConn) QueryContext(ctx context.Context, q string, args []driver.NamedValue) (driver.Rows, error) {
	r, err := c.Conn.QueryContext(ctx, q, args)
	return wrapDateRows(r, err)
}
func (c *dateConn) Prepare(q string) (driver.Stmt, error) {
	return c.PrepareContext(context.Background(), q)
}
func (c *dateConn) PrepareContext(ctx context.Context, q string) (driver.Stmt, error) {
	r, err := c.Conn.PrepareContext(ctx, q)
	if err != nil {
		return nil, err
	}
	return &dateStmt{r.(*stdlib.Stmt)}, nil
}

type dateStmt struct{ *stdlib.Stmt }

func (s *dateStmt) Query(args []driver.Value) (driver.Rows, error) {
	r, err := s.Stmt.Query(args)
	return wrapDateRows(r, err)
}
func (s *dateStmt) QueryContext(ctx context.Context, args []driver.NamedValue) (driver.Rows, error) {
	r, err := s.Stmt.QueryContext(ctx, args)
	return wrapDateRows(r, err)
}

type dateRows struct{ *stdlib.Rows }

func wrapDateRows(r driver.Rows, err error) (driver.Rows, error) {
	if err != nil {
		return nil, err
	}
	return &dateRows{r.(*stdlib.Rows)}, nil
}
func (r *dateRows) isDate(i int) bool { return r.Rows.ColumnTypeDatabaseTypeName(i) == "1116" }
func (r *dateRows) ColumnTypeDatabaseTypeName(i int) string {
	if r.isDate(i) {
		return "DATE"
	}
	return r.Rows.ColumnTypeDatabaseTypeName(i)
}
func (r *dateRows) ColumnTypeScanType(i int) reflect.Type {
	if r.isDate(i) {
		return reflect.TypeOf(time.Time{})
	}
	return r.Rows.ColumnTypeScanType(i)
}
func (r *dateRows) Next(dest []driver.Value) error {
	if err := r.Rows.Next(dest); err != nil {
		return err
	}
	for i, value := range dest {
		if value == nil || !r.isDate(i) {
			continue
		}
		var d OracleDate
		if err := d.Scan(value); err != nil {
			return err
		}
		if d.Time.Year() < 1 || d.Time.Year() > 9999 {
			return fmt.Errorf("DATE year outside AD1..9999")
		}
		dest[i] = d.Time.UTC()
	}
	return nil
}
