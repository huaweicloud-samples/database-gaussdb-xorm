package gaussdbxorm

import (
	"context"
	"errors"
	"fmt"

	"strings"
	"testing"
	"time"
	"xorm.io/builder"
	"xorm.io/xorm/schemas"
)

type ComplexRow struct {
	ID     int64  `xorm:"'id' pk"`
	Tenant int64  `xorm:"pk"`
	Name   string `xorm:"varchar(80)"`
	Score  int64
	Note   *string `xorm:"varchar(80) null"`
}
type LockedRow struct {
	ID      int64     `xorm:"'id' pk"`
	Name    string    `xorm:"varchar(80)"`
	Version int       `xorm:"version"`
	Created time.Time `xorm:"created timestamp"`
	Updated time.Time `xorm:"updated timestamp"`
	Deleted time.Time `xorm:"deleted timestamp"`
}
type DefaultRow struct {
	ID    int64  `xorm:"'id' pk"`
	Name  string `xorm:"varchar(20) default 'seed' comment('标签说明')"`
	Count int64  `xorm:"default 7"`
}
type WideDefaultRow struct {
	ID    int64  `xorm:"'id' pk"`
	Name  string `xorm:"varchar(100) default 'seed' comment('标签说明')"`
	Count int64  `xorm:"default 7"`
}
type JSONRow struct {
	ID   int64          `xorm:"'id' pk"`
	Data map[string]any `xorm:"json"`
	UUID string         `xorm:"'uuid' uuid"`
	At   time.Time      `xorm:"timestampz"`
}

func TestComplex(t *testing.T) {
	for _, label := range []string{"CENTRAL", "DIST"} {
		t.Run(label, func(t *testing.T) {
			c := labConfig(t, label)
			e := openLab(t, c)
			base := c.Schema + fmt.Sprintf(".xorm_complex_%d", time.Now().UnixNano())
			makeTable := func(suffix string, model any) string {
				tbl := base + suffix
				t.Cleanup(func() {
					if _, err := e.Exec("DROP TABLE IF EXISTS " + e.Quote(tbl)); err != nil {
						t.Error(err)
					}
				})
				if err := e.Table(tbl).Sync2(model); err != nil {
					t.Fatal(err)
				}
				return tbl
			}
			main := makeTable("", new(ComplexRow))
			other := makeTable("_other", new(ComplexRow))
			note := "备注"
			rows := []ComplexRow{{ID: 1, Tenant: 1, Name: "alpha", Score: 10, Note: &note}, {ID: 2, Tenant: 1, Name: "beta", Score: 20}, {ID: 3, Tenant: 1, Name: "gamma", Score: 30}, {ID: 4, Tenant: 2, Name: "alpha", Score: 40}, {ID: 5, Tenant: 2, Name: "omega", Score: 50}, {ID: 6, Tenant: 2, Name: "theta", Score: 60}}
			if n, err := e.Table(main).Insert(&rows); err != nil || n != 6 {
				t.Fatalf("fixtures %d %v", n, err)
			}
			if _, err := e.Table(other).Insert(&[]ComplexRow{{ID: 1, Tenant: 1, Name: "joined", Score: 100}, {ID: 4, Tenant: 2, Name: "joined", Score: 200}, {ID: 99, Tenant: 3, Name: "unmatched", Score: 300}}); err != nil {
				t.Fatal(err)
			}
			t.Run("CompositePrimaryKey", func(t *testing.T) {
				var row ComplexRow
				ok, err := e.Table(main).ID(schemas.PK{int64(2), int64(1)}).Get(&row)
				if err != nil || !ok || row.Name != "beta" {
					t.Fatalf("composite get %+v %v", row, err)
				}
				if _, err := e.Table(main).Insert(&ComplexRow{ID: 2, Tenant: 2, Name: "same_id_other_tenant"}); err != nil {
					t.Fatal(err)
				}
				if n, err := e.Table(main).ID(schemas.PK{int64(2), int64(2)}).Cols("score").Update(&ComplexRow{Score: 77}); err != nil || n != 1 {
					t.Fatalf("composite update %d %v", n, err)
				}
				if n, err := e.Table(main).ID(schemas.PK{int64(2), int64(2)}).Delete(new(ComplexRow)); err != nil || n != 1 {
					t.Fatalf("composite delete %d %v", n, err)
				}
			})
			t.Run("ConditionsAndEmptyIn", func(t *testing.T) {
				cond := builder.And(builder.Eq{"tenant": 1}, builder.Or(builder.Eq{"name": "alpha"}, builder.Gt{"score": 25}))
				n, err := e.Table(main).Where(cond).Count()
				if err != nil || n != 2 {
					t.Fatalf("nested condition %d %v", n, err)
				}
				n, err = e.Table(main).NotIn("name", []string{"alpha", "beta"}).Where("score BETWEEN ? AND ?", 25, 55).Count()
				if err != nil || n != 2 {
					t.Fatalf("notin between %d %v", n, err)
				}
				n, err = e.Table(main).In("id", []int64{}).Count()
				if err != nil || n != 0 {
					t.Fatalf("empty in %d %v", n, err)
				}
				n, err = e.Table(main).Where("note IS NULL").Count()
				if err != nil || n != 5 {
					t.Fatalf("null condition %d %v", n, err)
				}
			})
			t.Run("GroupedHavingDistinct", func(t *testing.T) {
				var groups []struct {
					Tenant int64
					Total  int64
				}
				err := e.Table(main).Select("tenant,SUM(score) AS total").GroupBy("tenant").Having("SUM(score)>100").Find(&groups)
				if err != nil || len(groups) != 1 || groups[0].Tenant != 2 || groups[0].Total != 150 {
					t.Fatalf("group %+v %v", groups, err)
				}
				var names []struct{ Name string }
				if err := e.Table(main).Distinct("name").Find(&names); err != nil || len(names) != 5 {
					t.Fatalf("distinct %+v %v", names, err)
				}
			})
			t.Run("LeftAndInnerJoins", func(t *testing.T) {
				for _, kind := range []string{"LEFT", "INNER"} {
					var result []struct {
						ID    int64 `xorm:"'id'"`
						Match *string
					}
					err := e.Table(main).Alias("a").Join(kind, []string{other, "b"}, "a.id=b.id AND a.tenant=b.tenant").Select("a.id,b.name AS match").Asc("a.id").Find(&result)
					expected := 6
					if kind == "INNER" {
						expected = 2
					}
					if err != nil || len(result) != expected {
						t.Fatalf("%s join %+v %v", kind, result, err)
					}
					if kind == "LEFT" && (result[1].Match != nil || result[0].Match == nil) {
						t.Fatal("outer join NULL mapping")
					}
				}
			})
			t.Run("SubqueryAndExists", func(t *testing.T) {
				sub := builder.Select("id").From(e.Quote(other)).Where(builder.Gt{"score": 150})
				var got []ComplexRow
				if err := e.Table(main).Where(builder.In("id", sub)).Find(&got); err != nil || len(got) != 1 || got[0].ID != 4 {
					t.Fatalf("subquery %+v %v", got, err)
				}
				n, err := e.Table(main).Alias("a").Where("EXISTS (SELECT 1 FROM "+e.Quote(other)+" b WHERE b.id=a.id AND b.tenant=a.tenant AND b.score>?)", 150).Count()
				if err != nil || n != 1 {
					t.Fatalf("exists %d %v", n, err)
				}
			})
			t.Run("OptimisticLockAndSoftDelete", func(t *testing.T) {
				tbl := makeTable("_lock", new(LockedRow))
				row := LockedRow{ID: 1, Name: "original"}
				if _, err := e.Table(tbl).Insert(&row); err != nil {
					t.Fatal(err)
				}
				var a, b LockedRow
				for _, ptr := range []*LockedRow{&a, &b} {
					if _, err := e.Table(tbl).ID(1).Get(ptr); err != nil {
						t.Fatal(err)
					}
				}
				if a.Version != 1 || a.Created.IsZero() {
					t.Fatalf("generated fields %+v", a)
				}
				a.Name = "winner"
				if n, err := e.Table(tbl).ID(1).Cols("name").Update(&a); err != nil || n != 1 {
					t.Fatalf("lock winner %d %v", n, err)
				}
				b.Name = "stale"
				if n, err := e.Table(tbl).ID(1).Cols("name").Update(&b); err != nil || n != 0 {
					t.Fatalf("stale overwrite %d %v", n, err)
				}
				var fresh LockedRow
				if _, err := e.Table(tbl).ID(1).Get(&fresh); err != nil || fresh.Name != "winner" || fresh.Version != 2 || fresh.Updated.IsZero() {
					t.Fatalf("version %+v %v", fresh, err)
				}
				if _, err := e.Table(tbl).ID(1).Delete(new(LockedRow)); err != nil {
					t.Fatal(err)
				}
				n, err := e.Table(tbl).Count(new(LockedRow))
				if err != nil || n != 0 {
					t.Fatalf("soft delete %d %v", n, err)
				}
				n, err = e.Table(tbl).Unscoped().Count(new(LockedRow))
				if err != nil || n != 1 {
					t.Fatalf("unscoped %d %v", n, err)
				}
			})
			t.Run("DefaultsCommentsAndWidening", func(t *testing.T) {
				tbl := makeTable("_defaults", new(DefaultRow))
				row := DefaultRow{ID: 1}
				if _, err := e.Table(tbl).Omit("name", "count").Insert(&row); err != nil {
					t.Fatal(err)
				}
				var got DefaultRow
				if _, err := e.Table(tbl).ID(1).Get(&got); err != nil || got.Name != "seed" || got.Count != 7 {
					t.Fatalf("defaults %+v %v", got, err)
				}
				_, cols, err := e.Dialect().GetColumns(e.DB(), context.Background(), strings.TrimPrefix(tbl, c.Schema+"."))
				if err != nil || cols["name"].Comment != "标签说明" {
					t.Fatalf("comment metadata %v %v", cols, err)
				}
				if err := e.Table(tbl).Sync2(new(WideDefaultRow)); err != nil {
					t.Fatal(err)
				}
				wide := strings.Repeat("长", 30)
				if n, err := e.Table(tbl).ID(1).Cols("name").Update(&WideDefaultRow{Name: wide}); err != nil || n != 1 {
					t.Fatalf("widen %d %v", n, err)
				}
				_, err = e.Table(tbl).ID(1).Cols("name").Update(&WideDefaultRow{Name: strings.Repeat("长", 34)})
				var pgerr interface{ SQLState() string }
				if !errors.As(err, &pgerr) || pgerr.SQLState() != "22001" {
					t.Fatalf("VARCHAR byte boundary: %v", err)
				}
				if err := e.Table(tbl).Sync2(new(WideDefaultRow)); err != nil {
					t.Fatal(err)
				}
				var actual WideDefaultRow
				if _, err := e.Table(tbl).ID(1).Get(&actual); err != nil || actual.Name != wide || actual.Count != 7 {
					t.Fatalf("migration preservation %+v %v", actual, err)
				}
			})
			t.Run("DistributedKeyUpdateRejection", func(t *testing.T) {
				if !c.Distributed {
					t.Skip("distributed-only constraint")
				}
				_, err := e.Table(main).ID(schemas.PK{int64(1), int64(1)}).Cols("id").Update(&ComplexRow{ID: 88})
				var pgerr interface{ SQLState() string }
				if !errors.As(err, &pgerr) || pgerr.SQLState() != "42P10" {
					t.Fatalf("distribution update: %v", err)
				}
				var row ComplexRow
				if ok, err := e.Table(main).ID(schemas.PK{int64(1), int64(1)}).Get(&row); err != nil || !ok || row.ID != 1 {
					t.Fatalf("failed update changed row: %+v %v", row, err)
				}
			})
			t.Run("PreparedRepeatedQueries", func(t *testing.T) {
				session := e.NewSession()
				defer session.Close()
				session.Prepare()
				for _, id := range []int64{1, 2, 6, 1} {
					var row ComplexRow
					if ok, err := session.Table(main).Where("id=?", id).Get(&row); err != nil || !ok || row.ID != id {
						t.Fatalf("prepared query %+v %v", row, err)
					}
				}
			})
			t.Run("ExplicitZeroAndNullUpdates", func(t *testing.T) {
				key := schemas.PK{int64(1), int64(1)}
				if n, err := e.Table(main).ID(key).Cols("score", "note").Nullable("note").Update(&ComplexRow{Score: 0, Note: nil}); err != nil || n != 1 {
					t.Fatalf("zero/null update %d %v", n, err)
				}
				var row ComplexRow
				if ok, err := e.Table(main).ID(key).Get(&row); err != nil || !ok || row.Score != 0 || row.Note != nil {
					t.Fatalf("zero/null roundtrip %+v %v", row, err)
				}
				if _, err := e.Table(main).ID(key).Cols("score", "note").Update(&ComplexRow{Score: 10, Note: &note}); err != nil {
					t.Fatal(err)
				}
			})
			t.Run("RowLockCancellationAndRecovery", func(t *testing.T) {
				locker := e.NewSession()
				defer locker.Close()
				if err := locker.Begin(); err != nil {
					t.Fatal(err)
				}
				if _, err := locker.QueryString("SELECT id FROM " + e.Quote(main) + " WHERE id=1 AND tenant=1 FOR UPDATE"); err != nil {
					t.Fatal(err)
				}
				ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
				defer cancel()
				started := time.Now()
				_, err := e.Context(ctx).Exec("UPDATE " + e.Quote(main) + " SET score=11 WHERE id=1 AND tenant=1")
				if err == nil || ctx.Err() != context.DeadlineExceeded || time.Since(started) < 100*time.Millisecond {
					t.Fatalf("lock wait cancellation: %v, ctx=%v", err, ctx.Err())
				}
				if err := locker.Rollback(); err != nil {
					t.Fatal(err)
				}
				recovery, cancelRecovery := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancelRecovery()
				if _, err := e.Context(recovery).Exec("UPDATE " + e.Quote(main) + " SET score=10 WHERE id=1 AND tenant=1"); err != nil {
					t.Fatalf("lock/pool recovery: %v", err)
				}
			})
			t.Run("QuotedCommentsAndLiteralSemicolon", func(t *testing.T) {
				tbl := base + "_quoted"
				t.Cleanup(func() {
					if _, err := e.Exec("DROP TABLE IF EXISTS " + e.Quote(tbl)); err != nil {
						t.Error(err)
					}
				})
				source, err := e.TableInfo(new(DefaultRow))
				if err != nil {
					t.Fatal(err)
				}
				model := schemas.NewTable(tbl, source.Type)
				model.Comment = "owner's table; 中文"
				for _, original := range source.Columns() {
					col := *original
					if col.Name == "name" {
						col.Default = "'a;b'"
						col.Comment = "owner's name; 中文"
					}
					model.AddColumn(&col)
				}
				ddl, _, err := e.Dialect().CreateTableSQL(context.Background(), e.DB(), model, tbl)
				if err != nil {
					t.Fatal(err)
				}
				if _, err := e.Exec(ddl); err != nil {
					t.Fatalf("quoted metadata DDL: %v", err)
				}
				if model.GetColumn("name").Comment != "owner's name; 中文" || model.Comment != "owner's table; 中文" {
					t.Fatal("SQL generation mutated metadata")
				}
				if _, err := e.Exec("INSERT INTO "+e.Quote(tbl)+" (id) VALUES (?)", 1); err != nil {
					t.Fatal(err)
				}
				var row DefaultRow
				if _, err := e.Table(tbl).ID(1).Get(&row); err != nil || row.Name != "a;b" {
					t.Fatalf("literal default %+v %v", row, err)
				}
				col := *model.GetColumn("name")
				col.Comment = "changed owner's comment"
				col.Length = 100
				if _, err := e.Exec(e.Dialect().ModifyColumnSQL(tbl, &col)); err != nil {
					t.Fatal(err)
				}
				col.Comment = "comment-only owner's update"
				modifier, ok := e.Dialect().(interface {
					ModifyColumnCommentSQL(string, *schemas.Column) string
				})
				if !ok {
					t.Fatal("standalone comment modifier unavailable")
				}
				if _, err := e.Exec(modifier.ModifyColumnCommentSQL(tbl, &col)); err != nil {
					t.Fatal(err)
				}
				added := col
				added.Name = "extra"
				if _, err := e.Exec(e.Dialect().AddColumnSQL(tbl, &added)); err != nil {
					t.Fatal(err)
				}
				_, cols, err := e.Dialect().GetColumns(e.DB(), context.Background(), strings.TrimPrefix(tbl, c.Schema+"."))
				if err != nil {
					t.Fatal(err)
				}
				if cols["name"].Comment != col.Comment || cols["extra"].Comment != col.Comment || cols["name"].Length != 100 {
					t.Fatalf("comment migration metadata %+v", cols)
				}
			})
			t.Run("JSONUUIDAndTimezone", func(t *testing.T) {
				tbl := makeTable("_types", new(JSONRow))
				row := JSONRow{ID: 1, Data: map[string]any{"name": "中文", "nested": map[string]any{"ok": true}}, UUID: "550e8400-e29b-41d4-a716-446655440000", At: time.Date(2024, 2, 29, 12, 30, 45, 123456000, time.FixedZone("UTC+8", 8*3600))}
				if _, err := e.Table(tbl).Insert(&row); err != nil {
					t.Fatal(err)
				}
				var got JSONRow
				if _, err := e.Table(tbl).ID(1).Get(&got); err != nil {
					t.Fatal(err)
				}
				if got.UUID != row.UUID || got.Data["name"] != "中文" || !got.At.Equal(row.At) {
					t.Fatalf("type roundtrip %+v", got)
				}
			})
		})
	}
}
