package gaussdbxorm

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"strings"
	"sync"
	"testing"
	"time"
	"xorm.io/builder"
	"xorm.io/xorm"
	"xorm.io/xorm/schemas"
)

// Extended acceptance scenarios beyond complex_test.go: window functions, CTEs,
// deep transactions, concurrency races, business flows, metadata and error paths.

type ExtItem struct {
	ID      int64  `xorm:"'id' pk autoincr"`
	Name    string `xorm:"varchar(200)"`
	Value   int64
	Score   float64
	Active  bool
	Memo    *string   `xorm:"varchar(500)"`
	Created time.Time `xorm:"timestamp"`
	Payload []byte    `xorm:"bytea"`
}

type ExtStock struct {
	ID    int64  `xorm:"'id' pk autoincr"`
	Name  string `xorm:"varchar(100)"`
	Stock int64
	Rev   int64
}

type ExtOrder struct {
	ID    int64  `xorm:"'id' pk autoincr"`
	Buyer string `xorm:"varchar(100)"`
	Total string `xorm:"decimal(18,2)"`
}

type ExtLine struct {
	ID      int64  `xorm:"'id' pk autoincr"`
	OrderID int64  `xorm:"'order_id' index"`
	SKU     string `xorm:"'sku' varchar(64)"`
	Qty     int64
}

type ExtBig struct {
	ID   int64  `xorm:"'id' pk autoincr"`
	Body string `xorm:"text"`
	Data []byte `xorm:"bytea"`
}

type ExtFixed struct {
	ID   int64  `xorm:"'id' pk"`
	Name string `xorm:"varchar(50)"`
}

type ExtNotNull struct {
	ID   int64  `xorm:"'id' pk autoincr"`
	Name string `xorm:"varchar(50) notnull"`
}

type ExtKV struct {
	ID  int64  `xorm:"'id' pk"`
	SKU string `xorm:"varchar(64)"`
	Qty int64
}

type ExtIndexProbe struct {
	ID   int64  `xorm:"'id' pk autoincr"`
	Name string `xorm:"varchar(60) index"`
}

type JSONProbeRow struct {
	ID int64     `xorm:"'id' pk autoincr"`
	At time.Time `xorm:"timestampz"`
}

func extTable(t *testing.T, e *xorm.Engine, schema, prefix string, model any) string {
	t.Helper()
	table := fmt.Sprintf("%s.%s_%d", schema, prefix, time.Now().UnixNano())
	t.Cleanup(func() {
		if _, err := e.Exec("DROP TABLE IF EXISTS " + e.Quote(table)); err != nil {
			t.Errorf("cleanup %s: %v", table, err)
		}
		exists, err := e.IsTableExist(table)
		if err != nil || exists {
			t.Errorf("cleanup verification %s: exists=%v error=%v", table, exists, err)
		}
	})
	if err := e.Table(table).Sync2(model); err != nil {
		t.Fatal(err)
	}
	return table
}

func requireSQLState(t *testing.T, err error, want string) {
	t.Helper()
	var state interface{ SQLState() string }
	if !errors.As(err, &state) || state.SQLState() != want {
		t.Fatalf("SQLSTATE want %s, got %v", want, err)
	}
}

func extCount(t *testing.T, e *xorm.Engine, table, cond string, args ...any) int64 {
	t.Helper()
	n, err := e.Table(table).Where(cond, args...).Count()
	if err != nil {
		t.Fatal(err)
	}
	return n
}

func TestExtQueries(t *testing.T) {
	for _, label := range []string{"CENTRAL", "DIST"} {
		t.Run(label, func(t *testing.T) {
			c := labConfig(t, label)
			e := openLab(t, c)
			table := extTable(t, e, c.Schema, "xorm_eq", new(ExtItem))
			rows := make([]ExtItem, 12)
			for i := range rows {
				rows[i] = ExtItem{Name: fmt.Sprintf("c_%02d", i), Value: int64(i), Score: float64(i) * 1.5, Active: i%2 == 0, Created: time.Date(2026, 1, i+1, 10, 0, 0, 0, time.UTC)}
			}
			if n, err := e.Table(table).Insert(&rows); err != nil || n != 12 {
				t.Fatalf("seed n=%d err=%v", n, err)
			}
			t.Run("GroupByHaving", func(t *testing.T) {
				var agg []struct {
					Active bool
					Cnt    int64
				}
				if err := e.Table(table).Select("active, count(*) AS cnt").GroupBy("active").Having("count(*) > 5").Find(&agg); err != nil {
					t.Fatal(err)
				}
				if len(agg) != 2 {
					t.Fatalf("groups=%d", len(agg))
				}
				for _, g := range agg {
					if g.Cnt != 6 {
						t.Fatalf("group cnt=%d", g.Cnt)
					}
				}
			})
			t.Run("SubqueryIn", func(t *testing.T) {
				var sub []ExtItem
				if err := e.Table(table).Where("id IN (SELECT id FROM " + e.Quote(table) + " WHERE value >= 8)").Find(&sub); err != nil {
					t.Fatal(err)
				}
				if len(sub) != 4 {
					t.Fatalf("subquery rows=%d", len(sub))
				}
			})
			t.Run("ExistsCorrelated", func(t *testing.T) {
				res, err := e.QueryString("SELECT count(*) AS n FROM " + e.Quote(table) + " a WHERE EXISTS (SELECT 1 FROM " + e.Quote(table) + " b WHERE b.value = a.value + 1)")
				if err != nil {
					t.Fatal(err)
				}
				if res[0]["n"] != "11" {
					t.Fatalf("exists count=%s", res[0]["n"])
				}
			})
			t.Run("WindowFunction", func(t *testing.T) {
				res, err := e.QueryString("SELECT name FROM (SELECT name, row_number() OVER (PARTITION BY active ORDER BY value DESC) AS rn FROM " + e.Quote(table) + ") w WHERE rn = 1 ORDER BY name")
				if err != nil {
					t.Fatal(err)
				}
				if len(res) != 2 || res[0]["name"] != "c_10" || res[1]["name"] != "c_11" {
					t.Fatalf("window top rows %+v", res)
				}
			})
			t.Run("CTE", func(t *testing.T) {
				res, err := e.QueryString("WITH big AS (SELECT * FROM " + e.Quote(table) + " WHERE value >= 6) SELECT count(*) AS n FROM big")
				if err != nil {
					t.Fatal(err)
				}
				if res[0]["n"] != "6" {
					t.Fatalf("cte count=%s", res[0]["n"])
				}
			})
			t.Run("UnionAll", func(t *testing.T) {
				res, err := e.QueryString("SELECT count(*) AS n FROM (SELECT name FROM " + e.Quote(table) + " WHERE value < 2 UNION ALL SELECT name FROM " + e.Quote(table) + " WHERE value > 9) u")
				if err != nil {
					t.Fatal(err)
				}
				if res[0]["n"] != "4" {
					t.Fatalf("union count=%s", res[0]["n"])
				}
			})
			t.Run("LeftJoinNull", func(t *testing.T) {
				lines := extTable(t, e, c.Schema, "xorm_eql", new(ExtLine))
				ln := []ExtLine{{SKU: "c_00", Qty: 1}, {SKU: "c_01", Qty: 2}, {SKU: "c_02", Qty: 3}}
				if _, err := e.Table(lines).Insert(&ln); err != nil {
					t.Fatal(err)
				}
				type joinRow struct {
					Name string
					Qty  int64
				}
				var jr []joinRow
				if err := e.Table(table).Alias("i").Join("LEFT", []string{lines, "l"}, "l.sku = i.name").Select("i.name AS name, COALESCE(l.qty, 0) AS qty").Find(&jr); err != nil {
					t.Fatal(err)
				}
				if len(jr) != 12 {
					t.Fatalf("left join rows=%d", len(jr))
				}
				sum, nonzero := int64(0), 0
				for _, r := range jr {
					sum += r.Qty
					if r.Qty > 0 {
						nonzero++
					}
				}
				if sum != 6 || nonzero != 3 {
					t.Fatalf("left join sum=%d nonzero=%d", sum, nonzero)
				}
			})
			t.Run("CaseWhenBucket", func(t *testing.T) {
				var br []struct {
					Bucket string
					Cnt    int64
				}
				if err := e.Table(table).Select("CASE WHEN value >= 6 THEN 'high' ELSE 'low' END AS bucket, count(*) AS cnt").GroupBy("bucket").Find(&br); err != nil {
					t.Fatal(err)
				}
				m := map[string]int64{}
				for _, r := range br {
					m[r.Bucket] = r.Cnt
				}
				if m["high"] != 6 || m["low"] != 6 {
					t.Fatalf("case buckets %+v", br)
				}
			})
			t.Run("AndOrNotIn", func(t *testing.T) {
				if n := extCount(t, e, table, "value >= ? AND value <= ?", 2, 4); n != 3 {
					t.Fatalf("and rows=%d", n)
				}
				if n := extCount(t, e, table, "name = ? OR name = ?", "c_00", "c_11"); n != 2 {
					t.Fatalf("or rows=%d", n)
				}
				n, err := e.Table(table).NotIn("name", "c_00", "c_01", "c_02").Count()
				if err != nil || n != 9 {
					t.Fatalf("notin rows=%d err=%v", n, err)
				}
			})
		})
	}
}

func TestExtORM(t *testing.T) {
	for _, label := range []string{"CENTRAL", "DIST"} {
		t.Run(label, func(t *testing.T) {
			c := labConfig(t, label)
			e := openLab(t, c)
			table := extTable(t, e, c.Schema, "xorm_ea", new(ExtItem))
			seed := ExtItem{Name: "adv_00", Value: 100, Score: 1.5, Active: true, Created: time.Date(2026, 2, 2, 2, 2, 2, 0, time.UTC)}
			if _, err := e.Table(table).Insert(&seed); err != nil {
				t.Fatal(err)
			}
			if seed.ID == 0 {
				t.Fatal("no id backfill")
			}
			batch := make([]ExtItem, 20)
			for i := range batch {
				batch[i] = ExtItem{Name: fmt.Sprintf("b_%02d", i), Value: int64(i)}
			}
			if n, err := e.Table(table).Insert(&batch); err != nil || n != 20 {
				t.Fatalf("batch n=%d err=%v", n, err)
			}
			t.Run("IncrDecrSetExpr", func(t *testing.T) {
				if _, err := e.Table(table).Where("id=?", seed.ID).Incr("value", 5).Update(map[string]any{"name": "adv_inc"}); err != nil {
					t.Fatal(err)
				}
				var got ExtItem
				if _, err := e.Table(table).ID(seed.ID).Get(&got); err != nil {
					t.Fatal(err)
				}
				if got.Value != 105 || got.Name != "adv_inc" {
					t.Fatalf("after incr %+v", got)
				}
				if _, err := e.Table(table).Where("id=?", seed.ID).Decr("value", 3).Update(map[string]any{"name": "adv_dec"}); err != nil {
					t.Fatal(err)
				}
				var afterDecr ExtItem
				if _, err := e.Table(table).ID(seed.ID).Get(&afterDecr); err != nil {
					t.Fatal(err)
				}
				if afterDecr.Value != 102 || afterDecr.Name != "adv_dec" {
					t.Fatalf("after decr %+v", afterDecr)
				}
				if _, err := e.Table(table).Where("id=?", seed.ID).SetExpr("value", "value * 2 + 1").Update(map[string]any{"name": "adv_expr"}); err != nil {
					t.Fatal(err)
				}
				var afterExpr ExtItem
				if _, err := e.Table(table).ID(seed.ID).Get(&afterExpr); err != nil {
					t.Fatal(err)
				}
				if afterExpr.Value != 205 || afterExpr.Name != "adv_expr" {
					t.Fatalf("after setexpr %+v", afterExpr)
				}
			})
			t.Run("IterateBuffer", func(t *testing.T) {
				count := 0
				err := e.Table(table).BufferSize(3).Iterate(new(ExtItem), func(i int, bean any) error {
					count++
					if _, ok := bean.(*ExtItem); !ok {
						return fmt.Errorf("bean type %T", bean)
					}
					return nil
				})
				if err != nil || count != 21 {
					t.Fatalf("iterate count=%d err=%v", count, err)
				}
			})
			t.Run("BuilderDeep", func(t *testing.T) {
				var one ExtItem
				found, err := e.Table(table).Where(builder.Eq{"name": "b_07"}).Get(&one)
				if err != nil || !found || one.Value != 7 {
					t.Fatalf("builder eq found=%v value=%d err=%v", found, one.Value, err)
				}
				var bin []ExtItem
				if err := e.Table(table).Where(builder.In("name", "b_01", "b_02", "b_03")).Find(&bin); err != nil || len(bin) != 3 {
					t.Fatalf("builder in rows=%d err=%v", len(bin), err)
				}
				var brange []ExtItem
				if err := e.Table(table).Where(builder.And(builder.Gt{"value": 15}, builder.Lt{"value": 19})).Find(&brange); err != nil || len(brange) != 3 {
					t.Fatalf("builder range rows=%d err=%v", len(brange), err)
				}
				var bn []ExtItem
				if err := e.Table(table).Where(builder.Or(builder.Like{"name", "b_1_"}, builder.Gte{"value": 19})).Find(&bn); err != nil || len(bn) != 11 {
					t.Fatalf("builder or rows=%d err=%v", len(bn), err)
				}
			})
			t.Run("OmitAndNullable", func(t *testing.T) {
				memo := "pointer memo"
				omitted := ExtItem{Name: "omit_row", Memo: &memo, Value: 5}
				if _, err := e.Table(table).Omit("created").Insert(&omitted); err != nil {
					t.Fatal(err)
				}
				var back ExtItem
				if _, err := e.Table(table).ID(omitted.ID).Get(&back); err != nil {
					t.Fatal(err)
				}
				if back.Name != "omit_row" || back.Memo == nil || *back.Memo != memo {
					t.Fatalf("omit roundtrip %+v", back)
				}
				if !back.Created.IsZero() {
					t.Fatalf("omitted created should be zero/NULL, got %v", back.Created)
				}
				nullMemo := ExtItem{Name: "nil_memo"}
				if _, err := e.Table(table).Insert(&nullMemo); err != nil {
					t.Fatal(err)
				}
				var back2 ExtItem
				if _, err := e.Table(table).ID(nullMemo.ID).Get(&back2); err != nil {
					t.Fatal(err)
				}
				if back2.Memo != nil {
					t.Fatalf("nil memo roundtrip %+v", back2.Memo)
				}
			})
			t.Run("ColsScopedUpdate", func(t *testing.T) {
				if n, err := e.Table(table).ID(seed.ID).Cols("value").Update(&ExtItem{Value: 7, Name: "should_not_change"}); err != nil || n != 1 {
					t.Fatalf("cols update n=%d err=%v", n, err)
				}
				var got ExtItem
				if _, err := e.Table(table).ID(seed.ID).Get(&got); err != nil {
					t.Fatal(err)
				}
				if got.Value != 7 || got.Name != "adv_expr" {
					t.Fatalf("cols update leaked name: %+v", got)
				}
			})
			t.Run("SQLDirectFind", func(t *testing.T) {
				var sqlRows []ExtItem
				if err := e.SQL("SELECT name, value FROM "+e.Quote(table)+" WHERE name LIKE ? ORDER BY value DESC", "b_%").Find(&sqlRows); err != nil {
					t.Fatal(err)
				}
				if len(sqlRows) != 20 || sqlRows[0].Value != 19 || sqlRows[19].Value != 0 {
					t.Fatalf("sql find rows=%d first=%d last=%d", len(sqlRows), sqlRows[0].Value, sqlRows[len(sqlRows)-1].Value)
				}
			})
		})
	}
}

func TestExtTypes(t *testing.T) {
	for _, label := range []string{"CENTRAL", "DIST"} {
		t.Run(label, func(t *testing.T) {
			c := labConfig(t, label)
			e := openLab(t, c)
			items := extTable(t, e, c.Schema, "xorm_et", new(ExtItem))
			ztable := extTable(t, e, c.Schema, "xorm_etz", new(JSONProbeRow))
			bigs := extTable(t, e, c.Schema, "xorm_ebig", new(ExtBig))
			t.Run("Int64Extremes", func(t *testing.T) {
				const maxI64 = int64(^uint64(0) >> 1)
				const minI64 = -maxI64 - 1
				extremes := []ExtItem{{Name: "max_i64", Value: maxI64}, {Name: "min_i64", Value: minI64}}
				if n, err := e.Table(items).Insert(&extremes); err != nil || n != 2 {
					t.Fatalf("insert n=%d err=%v", n, err)
				}
				for _, want := range []struct {
					name string
					v    int64
				}{{"max_i64", maxI64}, {"min_i64", minI64}} {
					var got ExtItem
					if ok, err := e.Table(items).Where("name = ?", want.name).Get(&got); err != nil || !ok {
						t.Fatalf("get %s: %v", want.name, err)
					}
					if got.Value != want.v {
						t.Fatalf("%s roundtrip=%d want=%d", want.name, got.Value, want.v)
					}
				}
			})
			t.Run("FloatPrecision", func(t *testing.T) {
				row := ExtItem{Name: "float_row", Score: 12345.678901}
				if _, err := e.Table(items).Insert(&row); err != nil {
					t.Fatal(err)
				}
				var got ExtItem
				if _, err := e.Table(items).ID(row.ID).Get(&got); err != nil {
					t.Fatal(err)
				}
				if diff := math.Abs(got.Score - 12345.678901); diff > 1e-9 {
					t.Fatalf("float roundtrip %v diff=%v", got.Score, diff)
				}
				t.Logf("float64 exact roundtrip: %v", got.Score == 12345.678901)
			})
			t.Run("TimestampSubSecondBoundary", func(t *testing.T) {
				// XORM formats plain `timestamp` writes at second granularity, so
				// sub-second values are truncated; `timestampz` preserves them.
				row := ExtItem{Name: "ts_row", Created: time.Date(2026, 3, 4, 5, 6, 7, 123456000, time.UTC)}
				if _, err := e.Table(items).Insert(&row); err != nil {
					t.Fatal(err)
				}
				var got ExtItem
				if _, err := e.Table(items).ID(row.ID).Get(&got); err != nil {
					t.Fatal(err)
				}
				if !got.Created.Equal(time.Date(2026, 3, 4, 5, 6, 7, 0, time.UTC)) {
					t.Fatalf("timestamp second-level roundtrip %v", got.Created)
				}
				zts := time.Date(2026, 3, 4, 5, 6, 7, 123456000, time.UTC)
				zrow := JSONProbeRow{At: zts}
				if _, err := e.Table(ztable).Insert(&zrow); err != nil {
					t.Fatal(err)
				}
				var zback JSONProbeRow
				if _, err := e.Table(ztable).ID(zrow.ID).Get(&zback); err != nil {
					t.Fatal(err)
				}
				if !zback.At.Equal(zts) || zback.At.Nanosecond() != 123456000 {
					t.Fatalf("timestampz microsecond roundtrip %v", zback.At)
				}
			})
			t.Run("SpecialTextRoundtrip", func(t *testing.T) {
				special := "引号'双引号\"反斜杠\\换行\n制表\t%通配_🚀🏴épée"
				row := ExtItem{Name: special}
				if _, err := e.Table(items).Insert(&row); err != nil {
					t.Fatal(err)
				}
				var got ExtItem
				if _, err := e.Table(items).ID(row.ID).Get(&got); err != nil {
					t.Fatal(err)
				}
				if got.Name != special {
					t.Fatalf("special text mismatch: %q vs %q", got.Name, special)
				}
			})
			t.Run("EmptyStringIsNull", func(t *testing.T) {
				row := ExtItem{Name: ""}
				if _, err := e.Table(items).Insert(&row); err != nil {
					t.Fatal(err)
				}
				var got ExtItem
				if _, err := e.Table(items).ID(row.ID).Get(&got); err != nil {
					t.Fatal(err)
				}
				if got.Name != "" {
					t.Fatalf("empty string read back %q", got.Name)
				}
				res, err := e.QueryString("SELECT count(*) AS n FROM "+e.Quote(items)+" WHERE id = $1 AND name IS NULL", row.ID)
				if err != nil {
					t.Fatal(err)
				}
				if len(res) != 1 || res[0]["n"] != "1" {
					t.Fatalf("empty string did not become NULL: %+v", res)
				}
			})
			t.Run("CrossTimezone", func(t *testing.T) {
				sh := time.Date(2026, 5, 20, 23, 30, 0, 0, time.FixedZone("+08", 8*3600))
				row := ExtItem{Name: "tz_row", Created: sh}
				if _, err := e.Table(items).Insert(&row); err != nil {
					t.Fatal(err)
				}
				var back ExtItem
				if _, err := e.Table(items).ID(row.ID).Get(&back); err != nil {
					t.Fatal(err)
				}
				if !back.Created.Equal(sh) {
					t.Fatalf("instant changed: %v vs %v", back.Created, sh)
				}
				if got := back.Created.UTC().Format("15:04"); got != "15:30" {
					t.Fatalf("stored wall clock %s want 15:30", got)
				}
			})
			t.Run("BigPayloads", func(t *testing.T) {
				body := strings.Repeat("x", 1<<20)
				data := make([]byte, 4<<20)
				for i := range data {
					data[i] = byte(i * 31)
				}
				big := ExtBig{Body: body, Data: data}
				if _, err := e.Table(bigs).Insert(&big); err != nil {
					t.Fatal(err)
				}
				var back ExtBig
				if _, err := e.Table(bigs).ID(big.ID).Get(&back); err != nil {
					t.Fatal(err)
				}
				if back.Body != body || !bytes.Equal(back.Data, data) {
					t.Fatalf("big payload mismatch body=%d data=%d", len(back.Body), len(back.Data))
				}
			})
		})
	}
}

func TestExtTransactions(t *testing.T) {
	for _, label := range []string{"CENTRAL", "DIST"} {
		t.Run(label, func(t *testing.T) {
			c := labConfig(t, label)
			e := openLab(t, c)
			table := extTable(t, e, c.Schema, "xorm_etx", new(ExtItem))
			t.Run("NestedSavepoints", func(t *testing.T) {
				s := e.NewSession()
				defer s.Close()
				if err := s.Begin(); err != nil {
					t.Fatal(err)
				}
				if _, err := s.Table(table).Insert(&ExtItem{Name: "sp_a"}); err != nil {
					t.Fatal(err)
				}
				if _, err := s.Exec("SAVEPOINT sp1"); err != nil {
					t.Fatal(err)
				}
				if _, err := s.Table(table).Insert(&ExtItem{Name: "sp_b"}); err != nil {
					t.Fatal(err)
				}
				if _, err := s.Exec("SAVEPOINT sp2"); err != nil {
					t.Fatal(err)
				}
				if _, err := s.Table(table).Insert(&ExtItem{Name: "sp_c"}); err != nil {
					t.Fatal(err)
				}
				if _, err := s.Exec("ROLLBACK TO SAVEPOINT sp2"); err != nil {
					t.Fatal(err)
				}
				if _, err := s.Exec("ROLLBACK TO SAVEPOINT sp1"); err != nil {
					t.Fatal(err)
				}
				if err := s.Commit(); err != nil {
					t.Fatal(err)
				}
				if n := extCount(t, e, table, "name = ?", "sp_a"); n != 1 {
					t.Fatalf("sp_a n=%d", n)
				}
				if n := extCount(t, e, table, "name = ?", "sp_b"); n != 0 {
					t.Fatalf("sp_b n=%d", n)
				}
				if n := extCount(t, e, table, "name = ?", "sp_c"); n != 0 {
					t.Fatalf("sp_c n=%d", n)
				}
			})
			t.Run("MidErrorRollback", func(t *testing.T) {
				s := e.NewSession()
				defer s.Close()
				if err := s.Begin(); err != nil {
					t.Fatal(err)
				}
				if _, err := s.Table(table).Insert(&ExtItem{Name: "mid_ok"}); err != nil {
					t.Fatal(err)
				}
				_, err := s.Exec("UPDATE " + e.Quote(table) + " SET no_such_column = 1")
				requireSQLState(t, err, "42703")
				if err := s.Rollback(); err != nil {
					t.Fatal(err)
				}
				if n := extCount(t, e, table, "name = ?", "mid_ok"); n != 0 {
					t.Fatalf("mid_ok leaked n=%d", n)
				}
			})
			t.Run("ForUpdateBlocking", func(t *testing.T) {
				a := ExtItem{Name: "lock_a"}
				if _, err := e.Table(table).Insert(&a); err != nil {
					t.Fatal(err)
				}
				lockStmt := "SELECT id FROM " + e.Quote(table) + " WHERE id = " + fmt.Sprintf("%d", a.ID) + " FOR UPDATE"
				for _, withLimit := range []bool{false, true} {
					stmt := lockStmt
					if withLimit {
						stmt = "SELECT id FROM " + e.Quote(table) + " WHERE id = " + fmt.Sprintf("%d", a.ID) + " LIMIT 1 FOR UPDATE"
					}
					_, err := e.QueryString(stmt)
					if err != nil {
						t.Fatal(err)
					}
					t.Logf("same-key raw FOR UPDATE limit=%v: %v", withLimit, err)
				}
				probe := e.NewSession()
				ok, err := probe.Table(table).Where("id=?", a.ID).ForUpdate().Get(new(ExtItem))
				probe.Close()
				if err != nil || !ok {
					t.Fatalf("ORM lock probe: found=%v err=%v", ok, err)
				}
				t.Logf("same-key ORM FOR UPDATE Get: %v", err)
				if c.Distributed {
					nonKey := e.NewSession()
					_, err := nonKey.Table(table).Where("name=?", "lock_a").ForUpdate().Get(new(ExtItem))
					nonKey.Close()
					requireSQLState(t, err, "0A000")
					t.Logf("non-key ORM FOR UPDATE rejected: %v", err)
				}

				s1 := e.NewSession()
				defer s1.Close()
				if err := s1.Begin(); err != nil {
					t.Fatal(err)
				}
				if _, err := s1.Exec(lockStmt); err != nil {
					t.Fatal(err)
				}
				_ = a // row exists; lock targets its id directly
				ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
				defer cancel()
				s2 := e.NewSession().Context(ctx)
				defer s2.Close()
				if err := s2.Begin(); err != nil {
					t.Fatal(err)
				}
				start := time.Now()
				_, err = s2.Exec(lockStmt)
				elapsed := time.Since(start)
				if !errors.Is(err, context.DeadlineExceeded) || ctx.Err() != context.DeadlineExceeded {
					t.Fatalf("expected context deadline, got %v", err)
				}
				if elapsed < 1500*time.Millisecond {
					t.Fatalf("FOR UPDATE returned early (%v): %v", elapsed, err)
				}
				if err := s1.Rollback(); err != nil {
					t.Fatal(err)
				}
				s3 := e.NewSession()
				defer s3.Close()
				if err := s3.Begin(); err != nil {
					t.Fatal(err)
				}
				if _, err := s3.Exec(lockStmt); err != nil {
					t.Fatal(err)
				}
				if err := s3.Commit(); err != nil {
					t.Fatal(err)
				}
				t.Logf("FOR UPDATE blocked %v then context aborted; lock released after rollback", elapsed)
			})
			t.Run("DeadlockRecovery", func(t *testing.T) {
				d1 := ExtItem{Name: "dl_1"}
				if _, err := e.Table(table).Insert(&d1); err != nil {
					t.Fatal(err)
				}
				d2 := ExtItem{Name: "dl_2"}
				if _, err := e.Table(table).Insert(&d2); err != nil {
					t.Fatal(err)
				}
				type outcome struct {
					err   error
					phase string
				}
				results := make(chan outcome, 2)
				ready := make(chan error, 2)
				release := make(chan struct{})
				run := func(first, second int64) {
					ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
					defer cancel()
					session := e.NewSession().Context(ctx)
					var result outcome
					defer func() {
						if err := session.Close(); err != nil && result.err == nil {
							result = outcome{err, "cleanup"}
						}
						results <- result
					}()
					err := session.Begin()
					if err == nil {
						var n int64
						n, err = session.Table(table).Where("id=?", first).Update(map[string]any{"value": 1})
						if err == nil && n != 1 {
							err = fmt.Errorf("first lock affected %d rows", n)
						}
					}
					ready <- err
					if err != nil {
						result = outcome{err, "setup"}
						return
					}
					select {
					case <-release:
					case <-ctx.Done():
						result = outcome{ctx.Err(), "barrier"}
						return
					}
					_, err = session.Table(table).Where("id=?", second).Update(map[string]any{"value": 1})
					if err != nil {
						result = outcome{err, "conflict"}
						return
					}
					result = outcome{session.Commit(), "commit"}
				}
				go run(d1.ID, d2.ID)
				go run(d2.ID, d1.ID)
				setup1, setup2 := <-ready, <-ready
				close(release)
				outcomes := []outcome{<-results, <-results}
				if setup1 != nil || setup2 != nil {
					t.Fatalf("deadlock setup failed: %v / %v", setup1, setup2)
				}
				detected, timeouts, commits := 0, 0, 0
				for _, r := range outcomes {
					if r.err == nil {
						if r.phase != "commit" {
							t.Fatal("unexpected success phase")
						}
						commits++
						continue
					}
					if r.phase != "conflict" {
						t.Fatalf("unexpected phase %s: %v", r.phase, r.err)
					}
					var state interface{ SQLState() string }
					if errors.As(r.err, &state) && state.SQLState() == "40P01" {
						detected++
					} else if c.Distributed && errors.Is(r.err, context.DeadlineExceeded) {
						timeouts++
					} else {
						t.Fatalf("unexpected conflict error: %v", r.err)
					}
					t.Logf("conflict outcome: %v", r.err)
				}
				if !c.Distributed && (detected != 1 || commits != 1) {
					t.Fatalf("expected one 40P01 and one commit: detected=%d commits=%d", detected, commits)
				}
				if c.Distributed && detected == 0 && timeouts == 0 {
					t.Fatal("no deadlock or timeout observed")
				}
				t.Logf("server 40P01=%d, deadline exits=%d, commits=%d; timeouts do not certify deadlock detection", detected, timeouts, commits)
				// Every worker closes before returning from its goroutine; prove both contested rows are usable again.
				recovery, cancelRecovery := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancelRecovery()
				if _, err := e.Context(recovery).Exec("UPDATE "+e.Quote(table)+" SET value=0 WHERE id IN (?,?)", d1.ID, d2.ID); err != nil {
					t.Fatalf("contested-row recovery: %v", err)
				}
				if err := e.Ping(); err != nil {
					t.Fatal(err)
				}
				if _, err := e.Table(table).Insert(&ExtItem{Name: "after_deadlock"}); err != nil {
					t.Fatal(err)
				}
			})
			t.Run("MVCCVisibility", func(t *testing.T) {
				s := e.NewSession()
				defer s.Close()
				if err := s.Begin(); err != nil {
					t.Fatal(err)
				}
				if _, err := s.Table(table).Insert(&ExtItem{Name: "mvcc_uncommitted"}); err != nil {
					t.Fatal(err)
				}
				if n := extCount(t, e, table, "name = ?", "mvcc_uncommitted"); n != 0 {
					t.Fatalf("read uncommitted data n=%d", n)
				}
				if err := s.Commit(); err != nil {
					t.Fatal(err)
				}
				if n := extCount(t, e, table, "name = ?", "mvcc_uncommitted"); n != 1 {
					t.Fatalf("committed data missing n=%d", n)
				}
			})
		})
	}
}

func TestExtConcurrency(t *testing.T) {
	for _, label := range []string{"CENTRAL", "DIST"} {
		t.Run(label, func(t *testing.T) {
			c := labConfig(t, label)
			e := openLab(t, c)
			table := extTable(t, e, c.Schema, "xorm_ec", new(ExtItem))
			t.Run("DuplicateKeyRace", func(t *testing.T) {
				fixed := extTable(t, e, c.Schema, "xorm_efix", new(ExtFixed))
				var wg sync.WaitGroup
				var mu sync.Mutex
				success, dup, other := 0, 0, 0
				for i := 0; i < 8; i++ {
					wg.Add(1)
					go func(i int) {
						defer wg.Done()
						if _, err := e.Table(fixed).Insert(&ExtFixed{ID: 42, Name: fmt.Sprintf("g_%d", i)}); err != nil {
							var state interface{ SQLState() string }
							if errors.As(err, &state) && state.SQLState() == "23505" {
								mu.Lock()
								dup++
								mu.Unlock()
							} else {
								t.Errorf("unexpected insert error: %v", err)
								mu.Lock()
								other++
								mu.Unlock()
							}
							return
						}
						mu.Lock()
						success++
						mu.Unlock()
					}(i)
				}
				wg.Wait()
				if success != 1 || dup != 7 || other != 0 {
					t.Fatalf("success=%d dup=%d other=%d", success, dup, other)
				}
				if n := extCount(t, e, fixed, "id = ?", int64(42)); n != 1 {
					t.Fatalf("rows=%d", n)
				}
			})
			t.Run("AtomicIncr", func(t *testing.T) {
				row := ExtItem{Name: "atomic", Value: 1000}
				if _, err := e.Table(table).Insert(&row); err != nil {
					t.Fatal(err)
				}
				var wg sync.WaitGroup
				errs := make(chan error, 16)
				for i := 0; i < 16; i++ {
					wg.Add(1)
					go func() {
						defer wg.Done()
						if _, err := e.Table(table).Where("id=?", row.ID).Incr("value", 1).Update(new(ExtItem)); err != nil {
							errs <- err
						}
					}()
				}
				wg.Wait()
				close(errs)
				for err := range errs {
					t.Error(err)
				}
				var got ExtItem
				if _, err := e.Table(table).ID(row.ID).Get(&got); err != nil {
					t.Fatal(err)
				}
				if got.Value != 1016 {
					t.Fatalf("atomic incr final=%d want=1016", got.Value)
				}
			})
			t.Run("PoolSaturation", func(t *testing.T) {
				one := c
				one.MaxOpenConns = 2
				ee := openLab(t, one)
				var wg sync.WaitGroup
				errs := make(chan error, 30)
				for i := 0; i < 10; i++ {
					wg.Add(1)
					go func() {
						defer wg.Done()
						for j := 0; j < 3; j++ {
							if _, err := ee.Table(table).Count(); err != nil {
								errs <- err
							}
						}
					}()
				}
				wg.Wait()
				close(errs)
				for err := range errs {
					t.Error(err)
				}
				stats := ee.DB().Stats()
				if stats.OpenConnections > 2 {
					t.Fatalf("pool limit exceeded open=%d", stats.OpenConnections)
				}
				if stats.InUse != 0 {
					t.Fatalf("connections leaked inuse=%d", stats.InUse)
				}
			})
			t.Run("ParallelReadWrite", func(t *testing.T) {
				target := extTable(t, e, c.Schema, "xorm_eprw", new(ExtItem))
				var wg sync.WaitGroup
				errs := make(chan error, 24)
				for w := 0; w < 8; w++ {
					wg.Add(1)
					go func(w int) {
						defer wg.Done()
						for i := 0; i < 10; i++ {
							if _, err := e.Table(target).Insert(&ExtItem{Name: fmt.Sprintf("w%d_i%d", w, i), Value: int64(i)}); err != nil {
								errs <- err
								return
							}
						}
					}(w)
				}
				for r := 0; r < 4; r++ {
					wg.Add(1)
					go func() {
						defer wg.Done()
						for i := 0; i < 15; i++ {
							if _, err := e.Table(target).Count(); err != nil {
								errs <- err
								return
							}
						}
					}()
				}
				wg.Wait()
				close(errs)
				for err := range errs {
					t.Error(err)
				}
				if n := extCount(t, e, target, "name LIKE ?", "w%"); n != 80 {
					t.Fatalf("inserted rows=%d want=80", n)
				}
			})
		})
	}
}

func TestExtBusiness(t *testing.T) {
	for _, label := range []string{"CENTRAL", "DIST"} {
		t.Run(label, func(t *testing.T) {
			c := labConfig(t, label)
			e := openLab(t, c)
			t.Run("OrderAtomicity", func(t *testing.T) {
				orders := extTable(t, e, c.Schema, "xorm_eord", new(ExtOrder))
				lines := extTable(t, e, c.Schema, "xorm_eline", new(ExtLine))
				stock := map[string]int64{"sku_a": 5, "sku_b": 3, "sku_c": 0}
				s := e.NewSession()
				defer s.Close()
				if err := s.Begin(); err != nil {
					t.Fatal(err)
				}
				oh := ExtOrder{Buyer: "buyer_fail", Total: "9.00"}
				if _, err := s.Table(orders).Insert(&oh); err != nil {
					t.Fatal(err)
				}
				insufficient := false
				for _, req := range []struct {
					sku string
					qty int64
				}{{"sku_a", 2}, {"sku_c", 2}} {
					if _, err := s.Table(lines).Insert(&ExtLine{OrderID: oh.ID, SKU: req.sku, Qty: req.qty}); err != nil {
						t.Fatal(err)
					}
					if req.qty > stock[req.sku] {
						insufficient = true
					}
				}
				if !insufficient {
					t.Fatal("test setup broken")
				}
				if err := s.Rollback(); err != nil {
					t.Fatal(err)
				}
				if n := extCount(t, e, orders, "buyer = ?", "buyer_fail"); n != 0 {
					t.Fatalf("failed order leaked n=%d", n)
				}
				if n := extCount(t, e, lines, "1=1"); n != 0 {
					t.Fatalf("failed lines leaked n=%d", n)
				}
				s2 := e.NewSession()
				defer s2.Close()
				if err := s2.Begin(); err != nil {
					t.Fatal(err)
				}
				oh2 := ExtOrder{Buyer: "buyer_ok", Total: "12.50"}
				if _, err := s2.Table(orders).Insert(&oh2); err != nil {
					t.Fatal(err)
				}
				for _, req := range []struct {
					sku string
					qty int64
				}{{"sku_a", 2}, {"sku_b", 3}} {
					if _, err := s2.Table(lines).Insert(&ExtLine{OrderID: oh2.ID, SKU: req.sku, Qty: req.qty}); err != nil {
						t.Fatal(err)
					}
				}
				if err := s2.Commit(); err != nil {
					t.Fatal(err)
				}
				res, err := e.QueryString("SELECT count(*) AS n FROM " + e.Quote(orders) + " o JOIN " + e.Quote(lines) + " l ON l.order_id = o.id WHERE o.buyer = 'buyer_ok'")
				if err != nil || res[0]["n"] != "2" {
					t.Fatalf("order join n=%s err=%v", res[0]["n"], err)
				}
			})
			t.Run("OptimisticDeduction", func(t *testing.T) {
				dt := extTable(t, e, c.Schema, "xorm_eded", new(ExtStock))
				item := ExtStock{Name: "gadget", Stock: 10}
				if _, err := e.Table(dt).Insert(&item); err != nil {
					t.Fatal(err)
				}
				var wg sync.WaitGroup
				var mu sync.Mutex
				success := 0
				for i := 0; i < 16; i++ {
					wg.Add(1)
					go func() {
						defer wg.Done()
						for attempt := 0; attempt < 20; attempt++ {
							var cur ExtStock
							if _, err := e.Table(dt).ID(item.ID).Get(&cur); err != nil {
								t.Errorf("get: %v", err)
								return
							}
							if cur.Stock <= 0 {
								return
							}
							n, err := e.Table(dt).Where("id=? AND rev=?", item.ID, cur.Rev).Update(map[string]any{"stock": cur.Stock - 1, "rev": cur.Rev + 1})
							if err != nil {
								t.Errorf("update: %v", err)
								return
							}
							if n == 1 {
								mu.Lock()
								success++
								mu.Unlock()
								return
							}
						}
					}()
				}
				wg.Wait()
				var fin ExtStock
				if _, err := e.Table(dt).ID(item.ID).Get(&fin); err != nil {
					t.Fatal(err)
				}
				mu.Lock()
				s := success
				mu.Unlock()
				if s != 10 {
					t.Fatalf("expected exactly 10 deductions, got %d", s)
				}
				if fin.Stock != 10-int64(s) || fin.Stock < 0 {
					t.Fatalf("stock=%d successes=%d", fin.Stock, s)
				}
				t.Logf("optimistic deduction: 16 workers, stock 10, successes=%d, final stock=%d", s, fin.Stock)
			})
			t.Run("UpsertCapability", func(t *testing.T) {
				mg := extTable(t, e, c.Schema, "xorm_emg", new(ExtKV))
				dk := extTable(t, e, c.Schema, "xorm_edk", new(ExtKV))
				merge := "MERGE INTO " + e.Quote(mg) + " t USING (SELECT 1 AS id, 5 AS qty FROM dual) s ON t.id = s.id WHEN MATCHED THEN UPDATE SET t.qty = t.qty + s.qty WHEN NOT MATCHED THEN INSERT (id, qty) VALUES (s.id, s.qty)"
				mergeErr := func() error {
					for i := 0; i < 2; i++ {
						if _, err := e.Exec(merge); err != nil {
							return err
						}
					}
					var got ExtKV
					ok, err := e.Table(mg).ID(1).Get(&got)
					if err != nil || !ok {
						return fmt.Errorf("read: %v", err)
					}
					if got.Qty != 10 {
						return fmt.Errorf("merge qty=%d want 10", got.Qty)
					}
					return nil
				}()
				dupStmt := "INSERT INTO " + e.Quote(dk) + " (id, qty) VALUES (1, 5) ON DUPLICATE KEY UPDATE qty = qty + 5"
				dupErr := func() error {
					for i := 0; i < 2; i++ {
						if _, err := e.Exec(dupStmt); err != nil {
							return err
						}
					}
					var got ExtKV
					ok, err := e.Table(dk).ID(1).Get(&got)
					if err != nil || !ok {
						return fmt.Errorf("read: %v", err)
					}
					if got.Qty != 10 {
						return fmt.Errorf("duplicate-key qty=%d want 10", got.Qty)
					}
					return nil
				}()
				if mergeErr == nil {
					t.Log("MERGE INTO upsert works")
				} else {
					t.Logf("MERGE INTO unsupported: %v", mergeErr)
				}
				if dupErr == nil {
					t.Log("INSERT ON DUPLICATE KEY UPDATE upsert works")
				} else {
					t.Logf("ON DUPLICATE KEY UPDATE unsupported: %v", dupErr)
				}
				if mergeErr != nil || dupErr != nil {
					t.Fatalf("both upserts required: MERGE=%v DUPLICATE=%v", mergeErr, dupErr)
				}
			})
			t.Run("Pagination500", func(t *testing.T) {
				pg := extTable(t, e, c.Schema, "xorm_epg", new(ExtItem))
				rows := make([]ExtItem, 500)
				for i := range rows {
					rows[i] = ExtItem{Name: fmt.Sprintf("p_%04d", i), Value: int64(i)}
				}
				if n, err := e.Table(pg).Insert(&rows); err != nil || n != 500 {
					t.Fatalf("seed n=%d err=%v", n, err)
				}
				seen := map[int64]bool{}
				lastID := int64(-1)
				for page := 0; page < 10; page++ {
					var batch []ExtItem
					if err := e.Table(pg).OrderBy("id").Limit(50, page*50).Find(&batch); err != nil {
						t.Fatal(err)
					}
					if len(batch) != 50 {
						t.Fatalf("page %d rows=%d", page, len(batch))
					}
					for _, r := range batch {
						if r.ID <= lastID {
							t.Fatalf("ordering broke at page %d id=%d last=%d", page, r.ID, lastID)
						}
						lastID = r.ID
						if seen[r.ID] {
							t.Fatalf("duplicate id %d", r.ID)
						}
						seen[r.ID] = true
					}
				}
				if len(seen) != 500 {
					t.Fatalf("unique rows=%d", len(seen))
				}
			})
		})
	}
}

func TestExtMetadataErrors(t *testing.T) {
	for _, label := range []string{"CENTRAL", "DIST"} {
		t.Run(label, func(t *testing.T) {
			c := labConfig(t, label)
			e := openLab(t, c)
			t.Run("IndexMetadata", func(t *testing.T) {
				md := extTable(t, e, c.Schema, "xorm_emd", new(ExtIndexProbe))
				bare := md[strings.LastIndex(md, ".")+1:]
				uqName := bare + "_uq"
				if _, err := e.Exec("CREATE UNIQUE INDEX " + e.Quote(uqName) + " ON " + e.Quote(md) + " (id, name)"); err != nil {
					t.Fatal(err)
				}
				metas, err := e.DBMetas()
				if err != nil {
					t.Fatal(err)
				}
				var found *schemas.Table
				for _, m := range metas {
					if m.Name == bare {
						found = m
					}
				}
				if found == nil {
					t.Fatal("table missing from DBMetas")
				}
				uniqueFound, normalFound := false, false
				for _, idx := range found.Indexes {
					if idx.Type == schemas.UniqueType {
						uniqueFound = true
					}
					if idx.Type == schemas.IndexType {
						normalFound = true
					}
				}
				if !uniqueFound || !normalFound {
					t.Fatalf("index types unique=%v normal=%v all=%+v", uniqueFound, normalFound, found.Indexes)
				}
			})
			t.Run("TableExistence", func(t *testing.T) {
				te := extTable(t, e, c.Schema, "xorm_ete", new(ExtItem))
				exists, err := e.IsTableExist(te)
				if err != nil || !exists {
					t.Fatalf("schema-qualified name exists=%v err=%v", exists, err)
				}
				if _, err := e.Exec("DROP TABLE " + e.Quote(te)); err != nil {
					t.Fatal(err)
				}
				exists, err = e.IsTableExist(te)
				if err != nil || exists {
					t.Fatalf("after drop exists=%v err=%v", exists, err)
				}
			})
			t.Run("ErrorSurfaces", func(t *testing.T) {
				_, err := e.Exec("SELEKT 1")
				requireSQLState(t, err, "42601")
				fixed := extTable(t, e, c.Schema, "xorm_eerr", new(ExtFixed))
				if _, err := e.Table(fixed).Insert(&ExtFixed{ID: 1, Name: "one"}); err != nil {
					t.Fatal(err)
				}
				_, err = e.Table(fixed).Insert(&ExtFixed{ID: 1, Name: "two"})
				requireSQLState(t, err, "23505")
				nn := extTable(t, e, c.Schema, "xorm_enn", new(ExtNotNull))
				_, err = e.Exec("INSERT INTO " + e.Quote(nn) + " (name) VALUES (NULL)")
				requireSQLState(t, err, "23502")
				_, err = e.Table(nn).Insert(&ExtNotNull{Name: ""})
				requireSQLState(t, err, "23502")
				if n := extCount(t, e, nn, "1=1"); n != 0 {
					t.Fatalf("failed inserts left %d rows", n)
				}
				_, err = e.QueryString("SELECT 1/0 AS v")
				requireSQLState(t, err, "22012")
				if err := e.Ping(); err != nil {
					t.Fatal("engine unhealthy after errors", err)
				}
				if _, err := e.Table(nn).Insert(&ExtNotNull{Name: "healthy"}); err != nil {
					t.Fatal(err)
				}
			})
		})
	}
}
