package gaussdbxorm

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"
	"xorm.io/xorm/schemas"
)

type ExpandedRow struct {
	ID   int64     `xorm:"'id' pk autoincr"`
	Name string    `xorm:"varchar(100)"`
	At   time.Time `xorm:"timestamp(6)"`
}
type ExpandedDate struct {
	ID       int64       `xorm:"'id' pk autoincr"`
	Name     string      `xorm:"varchar(100)"`
	At       OracleDate  `xorm:"date notnull"`
	Optional *OracleDate `xorm:"date null"`
}
type ExpandedDateOnly struct {
	ID int64      `xorm:"'id' pk autoincr"`
	At OracleDate `xorm:"date notnull"`
}

type ExpandedTimeDate struct {
	ID   int64     `xorm:"'id' pk autoincr"`
	Name string    `xorm:"varchar(100)"`
	At   time.Time `xorm:"date notnull"`
}

func TestExpansion(t *testing.T) {
	for _, label := range []string{"CENTRAL", "DIST"} {
		t.Run(label, func(t *testing.T) {
			c := labConfig(t, label)
			e := openLab(t, c)
			ctx := context.Background()
			t.Run("BatchIDsAndAtomicRollback", func(t *testing.T) {
				table := extTable(t, e, c.Schema, "xorm_expand_ids", new(ExpandedRow))
				rows := []ExpandedRow{{Name: "first"}, {Name: "second"}, {Name: "third"}}
				if n, err := InsertWithIDs(ctx, e, table, &rows); err != nil || n != 3 {
					t.Fatalf("batch n=%d err=%v", n, err)
				}
				seen := map[int64]bool{}
				for _, row := range rows {
					if row.ID == 0 || seen[row.ID] {
						t.Fatalf("invalid IDs %+v", rows)
					}
					seen[row.ID] = true
					var got ExpandedRow
					if ok, err := e.Table(table).ID(row.ID).Get(&got); err != nil || !ok || got.Name != row.Name {
						t.Fatalf("ID mapping %+v %v", got, err)
					}
				}
				pointers := []*ExpandedRow{{Name: "pointer1"}, {Name: "pointer2"}}
				if n, err := InsertWithIDs(ctx, e, table, &pointers); err != nil || n != 2 || pointers[0].ID == 0 || pointers[1].ID == 0 {
					t.Fatalf("pointer batch %d %v", n, err)
				}
				failed := []ExpandedRow{{ID: 42, Name: "rollback1"}, {ID: 42, Name: "rollback2"}}
				_, err := InsertWithIDs(ctx, e, table, &failed)
				requireSQLState(t, err, "23505")
				if failed[0].ID != 42 || failed[1].ID != 42 || extCount(t, e, table, "id=?", 42) != 0 {
					t.Fatal("batch rollback/IDs failed")
				}
				generatedFailure := []ExpandedRow{{Name: "generated_rollback"}, {ID: rows[0].ID, Name: "duplicate_existing"}}
				_, err = InsertWithIDs(ctx, e, table, &generatedFailure)
				requireSQLState(t, err, "23505")
				if generatedFailure[0].ID != 0 || generatedFailure[1].ID != rows[0].ID || extCount(t, e, table, "name=?", "generated_rollback") != 0 {
					t.Fatal("generated ID rollback failed")
				}
				cancelled, cancel := context.WithCancel(ctx)
				cancel()
				zero := []ExpandedRow{{Name: "cancel"}}
				if _, err := InsertWithIDs(cancelled, e, table, &zero); err == nil || zero[0].ID != 0 {
					t.Fatalf("cancelled batch %v", err)
				}
			})
			t.Run("DateExpressionInsertAndNull", func(t *testing.T) {
				table := extTable(t, e, c.Schema, "xorm_expand_date", new(ExpandedDate))
				instant := time.Date(2024, 2, 29, 12, 34, 56, 0, time.FixedZone("UTC+8", 8*3600))
				optional := OracleDate{Time: instant.Add(time.Second), Valid: true}
				row := ExpandedDate{Name: "valid", At: OracleDate{Time: instant, Valid: true}, Optional: &optional}
				if _, err := e.Table(table).Insert(&row); err == nil || !strings.Contains(err.Error(), "using TO_DATE") {
					t.Fatalf("native insert must require explicit DATE conversion: %v", err)
				}
				if n, err := InsertWithDates(ctx, e, table, &row); err != nil || n != 1 || row.ID == 0 {
					t.Fatalf("DATE insert %d %v", n, err)
				}
				var got ExpandedDate
				if ok, err := e.Table(table).ID(row.ID).Get(&got); err != nil || !ok || !got.At.Valid || !got.At.Time.Equal(instant) || got.Optional == nil || !got.Optional.Time.Equal(optional.Time) {
					t.Fatalf("DATE roundtrip %+v %v", got, err)
				}
				nullable := ExpandedDate{Name: "null_optional", At: row.At}
				if _, err := InsertWithDates(ctx, e, table, &nullable); err != nil {
					t.Fatal(err)
				}
				result, err := e.QueryString("SELECT count(*) AS n FROM "+e.Quote(table)+" WHERE id=? AND optional IS NULL", nullable.ID)
				if err != nil || len(result) != 1 || result[0]["n"] != "1" {
					t.Fatalf("NULL DATE %+v %v", result, err)
				}
				dateOnlyTable := extTable(t, e, c.Schema, "xorm_expand_dateonly", new(ExpandedDateOnly))
				dateOnly := ExpandedDateOnly{At: row.At}
				if _, err := InsertWithDates(ctx, e, dateOnlyTable, &dateOnly); err != nil || dateOnly.ID == 0 {
					t.Fatalf("DATE-only insert %+v %v", dateOnly, err)
				}
				var dateOnlyBack ExpandedDateOnly
				if ok, err := GetWithDates(ctx, e, dateOnlyTable, schemas.PK{dateOnly.ID}, &dateOnlyBack); err != nil || !ok || !dateOnlyBack.At.Time.Equal(instant) {
					t.Fatalf("DATE-only read %+v %v", dateOnlyBack, err)
				}
				changed := ExpandedDate{Name: "must_not_change", At: OracleDate{Time: instant.Add(time.Hour), Valid: true}}
				if n, err := UpdateWithDates(ctx, e, table, schemas.PK{row.ID}, &changed); err != nil || n != 1 {
					t.Fatalf("DATE update %d %v", n, err)
				}
				var updated ExpandedDate
				if ok, err := GetWithDates(ctx, e, table, schemas.PK{row.ID}, &updated); err != nil || !ok || updated.Name != "valid" || !updated.At.Time.Equal(changed.At.Time) || updated.Optional != nil {
					t.Fatalf("DATE update read %+v %v", updated, err)
				}
				if n, err := UpdateWithDates(ctx, e, table, schemas.PK{int64(-1)}, &changed); err != nil || n != 0 {
					t.Fatalf("missing key update %d %v", n, err)
				}
				if _, err := UpdateWithDates(ctx, e, table, schemas.PK{row.ID}, &ExpandedDate{}); err == nil {
					t.Fatal("NOT NULL DATE update accepted")
				} else {
					requireSQLState(t, err, "23502")
				}
				invalid := ExpandedDate{Name: "invalid"}
				_, err = InsertWithDates(ctx, e, table, &invalid)
				requireSQLState(t, err, "23502")
				if invalid.ID != 0 || extCount(t, e, table, "name=?", "invalid") != 0 {
					t.Fatal("failed DATE insert residual")
				}
			})
			t.Run("TimeDateWriteAndTimestampMicroseconds", func(t *testing.T) {
				table := extTable(t, e, c.Schema, "xorm_expand_timedate", new(ExpandedTimeDate))
				instant := time.Date(2024, 2, 29, 12, 34, 56, 0, time.FixedZone("UTC+8", 8*3600))
				row := ExpandedTimeDate{Name: "time_date", At: instant}
				if _, err := InsertWithDates(ctx, e, table, &row); err != nil {
					t.Fatal(err)
				}
				result, err := e.QueryString("SELECT TO_CHAR(at,'YYYY-MM-DD HH24:MI:SS') AS at FROM "+e.Quote(table)+" WHERE id=?", row.ID)
				if err != nil || len(result) != 1 || result[0]["at"] != instant.UTC().Format("2006-01-02 15:04:05") {
					t.Fatalf("time DATE write %+v %v", result, err)
				}
				var nativeBack ExpandedTimeDate
				if ok, err := GetWithDates(ctx, e, table, schemas.PK{row.ID}, &nativeBack); err != nil || !ok || !nativeBack.At.Equal(instant) {
					t.Fatalf("time.Time DATE read %+v %v", nativeBack, err)
				}
				precision := extTable(t, e, c.Schema, "xorm_expand_ts", new(ExpandedRow))
				ts := ExpandedRow{Name: "micro", At: instant.Add(123456 * time.Microsecond)}
				if _, err := e.Table(precision).Insert(&ts); err != nil {
					t.Fatal(err)
				}
				var back ExpandedRow
				if ok, err := e.Table(precision).ID(ts.ID).Get(&back); err != nil || !ok || !back.At.Equal(ts.At) {
					t.Fatalf("timestamp(6) %+v %v", back, err)
				}
			})
			t.Run("IndependentEngine", func(t *testing.T) {
				source := openLab(t, c)
				clone, env, err := CloneEngine(ctx, c)
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { clone.Close() })
				if clone.DB() == source.DB() || env.DataNodes == 0 && c.Distributed {
					t.Fatal("clone pool/deployment")
				}
				if err := source.Close(); err != nil {
					t.Fatal(err)
				}
				if err := clone.Ping(); err != nil {
					t.Fatalf("clone after source close: %v", err)
				}
				table := extTable(t, clone, c.Schema, "xorm_expand_clone", new(ExpandedRow))
				// extTable cleanup belongs to parent lifetime, so keep the clone alive until cleanup completes.
				if _, err := clone.Table(table).Insert(&ExpandedRow{Name: "independent"}); err != nil {
					t.Fatal(err)
				}
				if n := extCount(t, clone, table, "1=1"); n != 1 {
					t.Fatal(n)
				}
			})
			t.Run("CrossSchemaMetadataConcurrent", func(t *testing.T) {
				alternate := fmt.Sprintf("xorm_schema_%d", time.Now().UnixNano())
				if _, err := e.Exec("CREATE SCHEMA " + e.Quote(alternate)); err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() {
					if _, err := e.Exec("DROP SCHEMA " + e.Quote(alternate) + " CASCADE"); err != nil {
						t.Error(err)
					}
				})
				name := fmt.Sprintf("xorm_expand_meta_%d", time.Now().UnixNano())
				first := c.Schema + "." + name
				second := alternate + "." + name
				t.Cleanup(func() {
					if _, err := e.Exec("DROP TABLE IF EXISTS " + e.Quote(first)); err != nil {
						t.Error(err)
					}
				})
				if err := e.Table(first).Sync2(new(ExpandedRow)); err != nil {
					t.Fatal(err)
				}
				ddl := "CREATE TABLE " + e.Quote(second) + " (id bigint PRIMARY KEY, name integer, \"Mixed\" varchar(20))"
				if c.Distributed {
					ddl += " DISTRIBUTE BY HASH (id)"
				}
				if _, err := e.Exec(ddl); err != nil {
					t.Fatal(err)
				}
				if _, err := e.Exec("CREATE INDEX " + e.Quote(name+"_name_idx") + " ON " + e.Quote(second) + " (name)"); err != nil {
					t.Fatal(err)
				}
				var wg sync.WaitGroup
				errs := make(chan error, 20)
				for i := 0; i < 20; i++ {
					wg.Add(1)
					go func(i int) {
						defer wg.Done()
						target := first
						want := schemas.Varchar
						if i%2 == 1 {
							target = second
							want = schemas.Integer
						}
						exists, err := e.IsTableExist(target)
						if err != nil || !exists {
							errs <- fmt.Errorf("exist %s %v", target, err)
							return
						}
						_, cols, err := e.Dialect().GetColumns(e.DB(), ctx, target)
						if err != nil || cols["name"] == nil || cols["name"].SQLType.Name != want {
							errs <- fmt.Errorf("columns %s %+v %v", target, cols, err)
						}
					}(i)
				}
				wg.Wait()
				close(errs)
				for err := range errs {
					t.Error(err)
				}
				quoted := `"` + alternate + `"."` + name + `"`
				if exists, err := e.IsTableExist(quoted); err != nil || !exists {
					t.Fatalf("quoted metadata %v %v", exists, err)
				}
				if exists, err := e.Dialect().IsColumnExist(e.DB(), ctx, quoted, "Mixed"); err != nil || !exists {
					t.Fatalf("quoted column %v %v", exists, err)
				}
				indexes, err := e.Dialect().GetIndexes(e.DB(), ctx, quoted)
				if err != nil || len(indexes) != 1 {
					t.Fatalf("alternate indexes %+v %v", indexes, err)
				}
				if exists, err := e.IsTableExist("absent_schema." + name); err != nil || exists {
					t.Fatalf("schema isolation %v %v", exists, err)
				}
			})
			t.Run("ExplicitDestructiveMigration", func(t *testing.T) {
				table := extTable(t, e, c.Schema, "xorm_expand_migration", new(ExpandedRow))
				row := ExpandedRow{Name: strings.Repeat("a", 80)}
				if _, err := e.Table(table).Insert(&row); err != nil {
					t.Fatal(err)
				}
				_, err := e.Exec("ALTER TABLE " + e.Quote(table) + " ALTER COLUMN name TYPE varchar(10)")
				requireSQLState(t, err, "22001")
				var before ExpandedRow
				if ok, err := e.Table(table).ID(row.ID).Get(&before); err != nil || !ok || before.Name != row.Name {
					t.Fatalf("failed shrink changed data %+v %v", before, err)
				}
				if _, err := e.Table(table).ID(row.ID).Cols("name").Update(&ExpandedRow{Name: "short"}); err != nil {
					t.Fatal(err)
				}
				if _, err := e.Exec("ALTER TABLE " + e.Quote(table) + " ALTER COLUMN name TYPE varchar(10)"); err != nil {
					t.Fatal(err)
				}
				if _, err := e.Exec("ALTER TABLE " + e.Quote(table) + " DROP COLUMN at"); err != nil {
					t.Fatal(err)
				}
				_, columns, err := e.Dialect().GetColumns(e.DB(), ctx, table)
				if err != nil || columns["name"].Length != 10 || columns["at"] != nil {
					t.Fatalf("migration metadata %+v %v", columns, err)
				}
				if n := extCount(t, e, table, "id=? AND name=?", row.ID, "short"); n != 1 {
					t.Fatal("migration lost retained data")
				}
				if err := e.Table(table).Sync2(new(ExpandedRow)); err != nil {
					t.Fatal(err)
				}
			})
			t.Run("ExplicitIsolation", func(t *testing.T) {
				table := extTable(t, e, c.Schema, "xorm_expand_iso", new(ExpandedRow))
				row := ExpandedRow{Name: "before"}
				if _, err := e.Table(table).Insert(&row); err != nil {
					t.Fatal(err)
				}
				for _, level := range []sql.IsolationLevel{sql.LevelReadCommitted, sql.LevelRepeatableRead} {
					transaction, err := e.DB().BeginTx(ctx, &sql.TxOptions{Isolation: level})
					if err != nil {
						t.Fatal(err)
					}
					func() {
						defer transaction.Rollback()
						var before, after string
						query := "SELECT name FROM " + e.Quote(table) + " WHERE id=$1"
						if err := transaction.QueryRowContext(ctx, query, row.ID).Scan(&before); err != nil {
							t.Fatal(err)
						}
						next := "changed_" + strings.ReplaceAll(level.String(), " ", "_")
						if _, err := e.Table(table).ID(row.ID).Cols("name").Update(&ExpandedRow{Name: next}); err != nil {
							t.Fatal(err)
						}
						if err := transaction.QueryRowContext(ctx, query, row.ID).Scan(&after); err != nil {
							t.Fatal(err)
						}
						if level == sql.LevelReadCommitted && after != next || level == sql.LevelRepeatableRead && after != before {
							t.Fatalf("isolation %v before=%s after=%s", level, before, after)
						}
						if err := transaction.Commit(); err != nil {
							t.Fatal(err)
						}
					}()
				}
			})
		})
	}
}

func TestMetadataNameResolution(t *testing.T) {
	for _, test := range []struct{ input, schema, table string }{{"ABC", "public", "abc"}, {"other.t", "other", "t"}, {`"Other"."A.B"`, "Other", "A.B"}, {`"a""b"`, "public", `a"b`}} {
		schema, table, err := metadataName(test.input, "public")
		if err != nil || schema != test.schema || table != test.table {
			t.Fatalf("%s %s %s %v", test.input, schema, table, err)
		}
	}
	for _, bad := range []string{"", "a.", "a.b.c", `"bad`, "a;DROP TABLE x", "a..b"} {
		if _, _, err := metadataName(bad, "public"); err == nil {
			t.Fatalf("accepted %q", bad)
		}
	}
}
