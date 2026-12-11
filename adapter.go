// Package gaussdbxorm adapts XORM to GaussDB 507 in Oracle compatibility mode.
package gaussdbxorm

import (
	"context"
	"database/sql"
	"fmt"
	gauss "github.com/HuaweiCloudDeveloper/gaussdb-go"
	"github.com/HuaweiCloudDeveloper/gaussdb-go/stdlib"
	"regexp"
	"strings"
	"time"
	"xorm.io/xorm"
	"xorm.io/xorm/core"
	"xorm.io/xorm/dialects"
	"xorm.io/xorm/schemas"
)

const DriverName = "gaussdb"

var identifier = regexp.MustCompile(`^[a-z_][a-z0-9_]*$`)

type Config struct {
	DSN             string
	Schema          string
	Distributed     bool
	DistributionKey string
	MaxOpenConns    int
	// NativeDateReads decodes O-mode DATE OID1116 to time.Time. Raw connections
	// are wrapped; use NativeConnection when accessing the official connection.
	NativeDateReads bool
}

type Environment struct {
	Version, Compatibility string
	DataNodes              int
}

type gaussDriver struct{ dialects.Driver }

func (d gaussDriver) Parse(_ string, dsn string) (*dialects.URI, error) {
	c, err := gauss.ParseConfig(dsn)
	if err != nil {
		return nil, fmt.Errorf("invalid GaussDB connection configuration")
	}
	return &dialects.URI{DBType: schemas.POSTGRES, DBName: c.Database}, nil
}
func init() { dialects.RegisterDriver(DriverName, gaussDriver{dialects.QueryDriver("postgres")}) }

type gaussDialect struct {
	dialects.Dialect
	key string
}

func (d *gaussDialect) CreateTableSQL(ctx context.Context, q core.Queryer, t *schemas.Table, name string) (string, bool, error) {
	if d.key != "" {
		if t.GetColumn(d.key) == nil {
			return "", false, fmt.Errorf("distribution key %q is absent", d.key)
		}
		includes := func(cols []string) bool {
			for _, c := range cols {
				if c == d.key {
					return true
				}
			}
			return false
		}
		if len(t.PrimaryKeys) > 0 && !includes(t.PrimaryKeys) {
			return "", false, fmt.Errorf("primary key must include distribution key %q", d.key)
		}
		for _, idx := range t.Indexes {
			if idx.Type == schemas.UniqueType && !includes(idx.Cols) {
				return "", false, fmt.Errorf("unique index must include distribution key %q", d.key)
			}
		}
	}
	sql, ok, err := d.Dialect.CreateTableSQL(ctx, q, escapedCommentTable(t), name)
	if err != nil {
		return sql, ok, err
	}
	if d.key != "" {
		i := firstStatementEnd(sql)
		if i < 0 {
			i = len(sql)
		}
		sql = sql[:i] + ` DISTRIBUTE BY HASH ("` + d.key + `")` + sql[i:]
	}
	return sql, ok, nil
}

// NewEngine opens and verifies the server before returning an XORM engine.
// The caller owns Close. Schema must already exist.
func NewEngine(ctx context.Context, c Config) (*xorm.Engine, Environment, error) {
	var env Environment
	if !identifier.MatchString(c.Schema) {
		return nil, env, fmt.Errorf("explicit lowercase schema identifier required")
	}
	if c.Distributed && !identifier.MatchString(c.DistributionKey) {
		return nil, env, fmt.Errorf("valid distribution key required")
	}
	cc, err := gauss.ParseConfig(c.DSN)
	if err != nil {
		return nil, env, fmt.Errorf("invalid GaussDB connection configuration")
	}
	cc.DefaultQueryExecMode = gauss.QueryExecModeSimpleProtocol
	cc.RuntimeParams["timezone"] = "UTC"
	db := stdlib.OpenDB(*cc)
	if c.NativeDateReads {
		db.Close()
		db = sql.OpenDB(dateConnector{stdlib.GetConnector(*cc)})
	}
	fail := func(err error) (*xorm.Engine, Environment, error) { db.Close(); return nil, env, err }
	max := c.MaxOpenConns
	if max <= 0 {
		max = 8
	}
	db.SetMaxOpenConns(max)
	db.SetMaxIdleConns(max)
	db.SetConnMaxLifetime(30 * time.Minute)
	if err = db.PingContext(ctx); err != nil {
		return fail(err)
	}
	if err = db.QueryRowContext(ctx, "SELECT version()").Scan(&env.Version); err != nil {
		return fail(err)
	}
	if err = db.QueryRowContext(ctx, "SELECT datcompatibility FROM pg_database WHERE datname=current_database()").Scan(&env.Compatibility); err != nil {
		return fail(err)
	}
	if !strings.Contains(env.Version, "GaussDB") || !regexp.MustCompile(`\b507\.`).MatchString(env.Version) {
		return fail(fmt.Errorf("GaussDB 507 required"))
	}
	if env.Compatibility != "A" && env.Compatibility != "ORA" {
		return fail(fmt.Errorf("O compatibility required; got %s", env.Compatibility))
	}
	if err = db.QueryRowContext(ctx, "SELECT count(*) FROM pgxc_node WHERE node_type='D'").Scan(&env.DataNodes); err != nil {
		return fail(err)
	}
	if c.Distributed != (env.DataNodes > 0) {
		return fail(fmt.Errorf("deployment mismatch: data nodes=%d", env.DataNodes))
	}
	var exists bool
	if err = db.QueryRowContext(ctx, "SELECT EXISTS (SELECT 1 FROM pg_namespace WHERE nspname=$1)", c.Schema).Scan(&exists); err != nil {
		return fail(err)
	}
	if !exists {
		return fail(fmt.Errorf("schema %q must be provisioned", c.Schema))
	}
	base := dialects.QueryDialect(schemas.POSTGRES)
	if err = base.Init(&dialects.URI{DBType: schemas.POSTGRES, DBName: cc.Database, Schema: c.Schema}); err != nil {
		return fail(err)
	}
	key := ""
	if c.Distributed {
		key = c.DistributionKey
	}
	engine, err := xorm.NewEngineWithDialectAndDB(DriverName, "", &gaussDialect{Dialect: base, key: key}, core.FromDB(db))
	if err != nil {
		return fail(err)
	}
	engine.SetSchema(c.Schema)
	engine.SetTZLocation(time.UTC)
	engine.SetTZDatabase(time.UTC)
	return engine, env, nil
}

// Escape comments on copies so reusable XORM model metadata remains unchanged.
func escapedCommentColumn(col *schemas.Column) *schemas.Column {
	copied := *col
	copied.Comment = strings.ReplaceAll(col.Comment, "'", "''")
	return &copied
}
func escapedCommentTable(t *schemas.Table) *schemas.Table {
	copied := schemas.NewTable(t.Name, t.Type)
	copied.StoreEngine, copied.Charset, copied.Collation = t.StoreEngine, t.Charset, t.Collation
	copied.Comment = strings.ReplaceAll(t.Comment, "'", "''")
	copied.Indexes = t.Indexes
	for _, col := range t.Columns() {
		copied.AddColumn(escapedCommentColumn(col))
	}
	return copied
}
func (d *gaussDialect) AddColumnSQL(name string, col *schemas.Column) string {
	return d.Dialect.AddColumnSQL(name, escapedCommentColumn(col))
}
func (d *gaussDialect) ModifyColumnSQL(name string, col *schemas.Column) string {
	return d.Dialect.ModifyColumnSQL(name, escapedCommentColumn(col))
}
func (d *gaussDialect) ModifyColumnCommentSQL(name string, col *schemas.Column) string {
	if !strings.Contains(name, ".") && d.URI().Schema != "" {
		name = d.URI().Schema + "." + name
	}
	return fmt.Sprintf("COMMENT ON COLUMN %s.%s IS '%s'", d.Quoter().Quote(name), d.Quoter().Quote(col.Name), escapedCommentColumn(col).Comment)
}

// Generated DDL can contain semicolons inside quoted defaults or identifiers.
func firstStatementEnd(sql string) int {
	var quote byte
	for i := 0; i < len(sql); i++ {
		ch := sql[i]
		if quote != 0 {
			if ch == quote {
				if i+1 < len(sql) && sql[i+1] == quote {
					i++
				} else {
					quote = 0
				}
			}
		} else if ch == '\'' || ch == '"' {
			quote = ch
		} else if ch == ';' {
			return i
		}
	}
	return -1
}
