package gaussdbxorm

import (
	"context"
	"fmt"
	"os"
	"strings"
	"sync"
	"testing"
	"time"
)

type Item struct {
	ID      int64  `xorm:"'id' pk autoincr unique(business)"`
	Name    string `xorm:"varchar(100) unique(business)"`
	Value   int64
	Active  bool
	Created time.Time `xorm:"timestamp"`
	Payload []byte    `xorm:"bytea"`
}

func TestLive(t *testing.T) {
	for _, label := range []string{"CENTRAL", "DIST"} {
		t.Run(label, func(t *testing.T) {
			if os.Getenv(label+"_PASSWORD") == "" {
				t.Skip("live credentials missing")
			}
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			quote := func(s string) string {
				r := ""
				for _, v := range s {
					if v == '\\' || v == '\'' {
						r += "\\"
					}
					r += string(v)
				}
				return "'" + r + "'"
			}
			dsn := fmt.Sprintf("host=%s port=%s dbname=%s user=%s password=%s sslmode=disable connect_timeout=5", os.Getenv(label+"_HOST"), os.Getenv(label+"_PORT"), os.Getenv(label+"_DB"), os.Getenv(label+"_USER"), quote(os.Getenv(label+"_PASSWORD")))
			schema := "public"
			if label == "DIST" {
				schema = os.Getenv("DIST_SCHEMA")
			}
			e, env, err := NewEngine(ctx, Config{DSN: dsn, Schema: schema, Distributed: label == "DIST", DistributionKey: "id"})
			if err != nil {
				t.Fatal(err)
			}
			defer e.Close()
			t.Logf("environment: %+v", env)
			name := fmt.Sprintf("xorm_item_%d", time.Now().UnixNano())
			table := schema + "." + name
			// Distributed unique keys must include the distribution key.
			err = e.Table(table).Sync2(new(Item))
			if err != nil {
				t.Fatal(err)
			}
			defer func() {
				if _, err := e.Exec(`DROP TABLE "` + schema + `"."` + name + `"`); err != nil {
					t.Error(err)
				}
			}()
			t.Run("CRUD", func(t *testing.T) {
				row := Item{Name: "中文 ' OR 1=1 --", Value: 9007199254740993, Active: true, Created: time.Date(2024, 2, 29, 12, 30, 0, 0, time.UTC), Payload: []byte{0, 1, 255}}
				n, err := e.Table(table).Insert(&row)
				if err != nil || n != 1 || row.ID == 0 {
					t.Fatalf("insert n=%d id=%d err=%v", n, row.ID, err)
				}
				var got Item
				ok, err := e.Table(table).ID(row.ID).Get(&got)
				if err != nil || !ok {
					t.Fatal(err)
				}
				if got.Name != row.Name || got.Value != row.Value || !got.Active || !got.Created.Equal(row.Created) || string(got.Payload) != string(row.Payload) {
					t.Fatalf("roundtrip mismatch: %+v", got)
				}
				n, err = e.Table(table).ID(row.ID).Cols("value").Update(&Item{Value: 42})
				if err != nil || n != 1 {
					t.Fatal(err)
				}
				count, err := e.Table(table).Where("name=?", row.Name).Count()
				if err != nil || count != 1 {
					t.Fatalf("count=%d %v", count, err)
				}
			})
			t.Run("Rollback", func(t *testing.T) {
				s := e.NewSession()
				defer s.Close()
				if err := s.Begin(); err != nil {
					t.Fatal(err)
				}
				_, err := s.Table(table).Insert(&Item{Name: "rollback", Value: 7})
				if err != nil {
					t.Fatal(err)
				}
				if err = s.Rollback(); err != nil {
					t.Fatal(err)
				}
				n, err := e.Table(table).Where("name=?", "rollback").Count()
				if err != nil || n != 0 {
					t.Fatalf("rollback count=%d err=%v", n, err)
				}
			})
			t.Run("SyncAndQuery", func(t *testing.T) {
				if err := e.Table(table).Sync2(new(Item)); err != nil {
					t.Fatal(err)
				}
				batch := []Item{{Name: "batch_a", Value: 10}, {Name: "batch_b", Value: 20}, {Name: "batch_c", Value: 30}}
				if n, err := e.Table(table).Insert(&batch); err != nil || n != 3 {
					t.Fatalf("batch n=%d err=%v", n, err)
				}
				var rows []Item
				if err := e.Table(table).In("name", []string{"batch_a", "batch_b", "batch_c"}).Desc("value").Limit(2, 1).Find(&rows); err != nil {
					t.Fatal(err)
				}
				if len(rows) != 2 || rows[0].Value != 20 || rows[1].Value != 10 {
					t.Fatalf("pagination %+v", rows)
				}
				sum, err := e.Table(table).Where("name LIKE ?", "batch_%").Sum(new(Item), "value")
				if err != nil || sum != 60 {
					t.Fatalf("sum=%v %v", sum, err)
				}
				var join []struct{ Name string }
				if err := e.Table(table).Alias("a").Join("INNER", []string{table, "b"}, "a.id=b.id").Select("a.name").Find(&join); err != nil || len(join) != 4 {
					t.Fatalf("join count=%d %v", len(join), err)
				}
				if n, err := e.Table(table).Where("name LIKE ?", "batch_%").Delete(new(Item)); err != nil || n != 3 {
					t.Fatalf("delete n=%d %v", n, err)
				}
			})
			t.Run("TypesAndNull", func(t *testing.T) {
				var exact string
				if err := e.DB().QueryRow("SELECT CAST($1 AS numeric(38,8))", "123456789012345678901234567890.12345678").Scan(&exact); err != nil || exact != "123456789012345678901234567890.12345678" {
					t.Fatalf("numeric %s %v", exact, err)
				}
				var empty bool
				if err := e.DB().QueryRow("SELECT CAST($1 AS text) IS NULL", "").Scan(&empty); err != nil || !empty {
					t.Fatalf("empty string %v %v", empty, err)
				}
				var d OracleDate
				if err := e.DB().QueryRow("SELECT TO_DATE($1,'YYYY-MM-DD HH24:MI:SS')", "2024-02-29 12:30:45").Scan(&d); err != nil {
					t.Fatal(err)
				}
				if !d.Valid || d.Time.Format("2006-01-02 15:04:05") != "2024-02-29 12:30:45" {
					t.Fatalf("DATE %+v", d)
				}
				if err := e.DB().QueryRow("SELECT NULL::date").Scan(&d); err != nil || d.Valid {
					t.Fatalf("NULL DATE %+v %v", d, err)
				}
			})
			t.Run("CommitSavepointAndRecovery", func(t *testing.T) {
				sess := e.NewSession()
				defer sess.Close()
				if err := sess.Begin(); err != nil {
					t.Fatal(err)
				}
				if _, err := sess.Table(table).Insert(&Item{Name: "commit", Value: 99}); err != nil {
					t.Fatal(err)
				}
				if _, err := sess.Exec("SAVEPOINT xorm_sp"); err != nil {
					t.Fatal(err)
				}
				if _, err := sess.Table(table).Insert(&Item{Name: "savepoint"}); err != nil {
					t.Fatal(err)
				}
				if _, err := sess.Exec("ROLLBACK TO SAVEPOINT xorm_sp"); err != nil {
					t.Fatal(err)
				}
				if err := sess.Commit(); err != nil {
					t.Fatal(err)
				}
				n, err := e.Table(table).Where("name=?", "savepoint").Count()
				if err != nil || n != 0 {
					t.Fatal("savepoint rollback failed", err)
				}
				var first Item
				if _, err := e.Table(table).Where("name=?", "commit").Get(&first); err != nil {
					t.Fatal(err)
				}
				if _, err := e.Table(table).Insert(&first); err == nil {
					t.Fatal("duplicate primary key must fail")
				}
				if err := e.Ping(); err != nil {
					t.Fatal("recovery", err)
				}
			})
			t.Run("PoolAndCancellation", func(t *testing.T) {
				var wg sync.WaitGroup
				for i := 0; i < 20; i++ {
					wg.Add(1)
					go func() {
						defer wg.Done()
						if _, err := e.Table(table).Count(); err != nil {
							t.Error(err)
						}
					}()
				}
				wg.Wait()
				if e.DB().Stats().OpenConnections > 8 {
					t.Fatal("pool limit exceeded")
				}
				cc, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
				defer cancel()
				if _, err := e.DB().ExecContext(cc, "SELECT pg_sleep(2)"); err == nil {
					t.Fatal("expected cancellation")
				}
				if err := e.Ping(); err != nil {
					t.Fatal("pool recovery", err)
				}
			})
			if label == "DIST" {
				t.Run("Distribution", func(t *testing.T) {
					var kind string
					var keys string
					if err := e.DB().QueryRow("SELECT p.pclocatortype,p.pcattnum::text FROM pgxc_class p JOIN pg_class c ON c.oid=p.pcrelid JOIN pg_namespace n ON n.oid=c.relnamespace WHERE c.relname=$1 AND n.nspname=$2", name, schema).Scan(&kind, &keys); err != nil {
						t.Fatal(err)
					}
					if kind != "H" || keys != "1" {
						t.Fatalf("distribution %s %s", kind, keys)
					}
					rows, err := e.QueryString("EXPLAIN SELECT * FROM " + e.Quote(table))
					if err != nil {
						t.Fatal(err)
					}
					found := false
					for _, row := range rows {
						for _, v := range row {
							if strings.Contains(v, "All datanodes") {
								found = true
							}
						}
					}
					if !found {
						t.Fatalf("cross-DN plan missing %+v", rows)
					}
					before, err := e.Table(table).Count()
					if err != nil {
						t.Fatal(err)
					}
					batch := make([]Item, 40)
					for i := range batch {
						batch[i] = Item{Name: fmt.Sprintf("shard_%d", i), Value: int64(i)}
					}
					if _, err := e.Table(table).Insert(&batch); err != nil {
						t.Fatal(err)
					}
					if n, err := e.Table(table).Count(); err != nil || n != before+int64(len(batch)) {
						t.Fatalf("coordinator row count %d, err=%v", n, err)
					}
					t.Run("PerDNRows", func(t *testing.T) {
						if os.Getenv("XORM_VERIFY_DN_ROWS") != "1" {
							t.Skip("set XORM_VERIFY_DN_ROWS=1 with EXECUTE DIRECT permission")
						}
						// EXECUTE DIRECT collects actual per-DN counts through the CN.
						nodes, err := e.QueryString("SELECT node_name FROM pgxc_node WHERE node_type='D'")
						if err != nil {
							t.Fatal(err)
						}
						total := 0
						for _, node := range nodes {
							nn := node["node_name"]
							if !identifier.MatchString(nn) {
								t.Fatal("invalid node name")
							}
							query := "EXECUTE DIRECT ON (" + nn + ") 'SELECT count(*) AS n FROM " + e.Quote(table) + "'"
							counts, err := e.QueryString(query)
							if err != nil {
								t.Fatal(err)
							}
							if len(counts) != 1 {
								t.Fatal(counts)
							}
							var n int
							if _, err := fmt.Sscanf(counts[0]["n"], "%d", &n); err != nil {
								t.Fatal(err)
							}
							if n == 0 {
								t.Fatal("DN has no data")
							}
							total += n
							t.Logf("DN %s rows=%d", nn, n)
						}
						if int64(total) != before+int64(len(batch)) {
							t.Fatalf("DN total=%d", total)
						}
					})

					sess := e.NewSession()
					defer sess.Close()
					if err := sess.Begin(); err != nil {
						t.Fatal(err)
					}
					if n, err := sess.Table(table).Where("name LIKE ?", "shard_%").Cols("value").Update(&Item{Value: 555}); err != nil || n != 40 {
						t.Fatalf("cross-DN update %d %v", n, err)
					}
					if err := sess.Rollback(); err != nil {
						t.Fatal(err)
					}
					if n, err := e.Table(table).Where("value=?", 555).Count(); err != nil || n != 0 {
						t.Fatalf("cross-DN rollback %d %v", n, err)
					}
					if err := sess.Begin(); err != nil {
						t.Fatal(err)
					}
					if _, err := sess.Table(table).Where("name LIKE ?", "shard_%").Cols("value").Update(&Item{Value: 777}); err != nil {
						t.Fatal(err)
					}
					if err := sess.Commit(); err != nil {
						t.Fatal(err)
					}
					if n, err := e.Table(table).Where("value=?", 777).Count(); err != nil || n != 40 {
						t.Fatalf("cross-DN commit %d %v", n, err)
					}

					t.Log(rows)
				})
			}

			t.Run("ModelDecimalAndDate", func(t *testing.T) {
				tbl := table + "_types"
				if err := e.Table(tbl).Sync2(new(TypeRecord)); err != nil {
					t.Fatal(err)
				}
				defer e.Exec("DROP TABLE " + e.Quote(tbl))
				record := TypeRecord{Amount: "123456789012345678901234567890.12345678"}
				if _, err := e.Table(tbl).Omit("event_date").Insert(&record); err != nil {
					t.Fatal(err)
				}
				if _, err := e.Exec("UPDATE "+e.Quote(tbl)+" SET event_date=TO_DATE(?, 'YYYY-MM-DD HH24:MI:SS') WHERE id=?", "2024-02-29 12:30:45", record.ID); err != nil {
					t.Fatal(err)
				}
				var got TypeRecord
				if ok, err := e.Table(tbl).ID(record.ID).Get(&got); err != nil || !ok {
					t.Fatal(err)
				}
				if got.Amount != record.Amount || !got.EventDate.Valid || got.EventDate.Time.Format("2006-01-02 15:04:05") != "2024-02-29 12:30:45" {
					t.Fatalf("model types %+v", got)
				}
				if err := e.Table(tbl).Sync2(new(TypeRecord)); err != nil {
					t.Fatal(err)
				}
			})

			t.Run("MultiTableTransaction", func(t *testing.T) {
				other := table + "_tx"
				if err := e.Table(other).Sync2(new(Item)); err != nil {
					t.Fatal(err)
				}
				defer e.Exec("DROP TABLE " + e.Quote(other))
				sess := e.NewSession()
				defer sess.Close()
				if err := sess.Begin(); err != nil {
					t.Fatal(err)
				}
				if _, err := sess.Table(table).Insert(&Item{Name: "atomic"}); err != nil {
					t.Fatal(err)
				}
				if _, err := sess.Table(other).Insert(&Item{Name: "atomic"}); err != nil {
					t.Fatal(err)
				}
				if err := sess.Rollback(); err != nil {
					t.Fatal(err)
				}
				for _, tbl := range []string{table, other} {
					if n, err := e.Table(tbl).Where("name=?", "atomic").Count(); err != nil || n != 0 {
						t.Fatalf("atomic rollback %s %d %v", tbl, n, err)
					}
				}
			})

			t.Run("Migration", func(t *testing.T) {
				before, err := e.Table(table).Count()
				if err != nil {
					t.Fatal(err)
				}
				if err := e.Table(table).Sync2(new(MigratedItem)); err != nil {
					t.Fatal(err)
				}
				if err := e.Table(table).Sync2(new(MigratedItem)); err != nil {
					t.Fatal(err)
				}
				after, err := e.Table(table).Count()
				if err != nil || before != after {
					t.Fatal("migration lost data", err)
				}
				if _, err := e.Table(table).Where("name=?", "commit").Cols("extra").Update(&MigratedItem{Extra: "new"}); err != nil {
					t.Fatal(err)
				}
			})
			if label == "DIST" {
				t.Run("InvalidUniqueKey", func(t *testing.T) {
					bad := schema + "." + name + "_bad"
					if err := e.Table(bad).Sync2(new(InvalidItem)); err == nil {
						e.Exec("DROP TABLE " + e.Quote(bad))
						t.Fatal("invalid unique key accepted")
					}
					exists, err := e.IsTableExist(bad)
					if err != nil || exists {
						t.Fatalf("partial invalid table exists=%v %v", exists, err)
					}
				})
			}

			t.Run("Metadata", func(t *testing.T) {
				metas, err := e.DBMetas()
				if err != nil {
					t.Fatal(err)
				}
				found := false
				for _, m := range metas {
					if m.Name == name {
						found = true
					}
				}
				if !found {
					t.Fatal("table missing from metadata")
				}
			})
		})
	}
}

type MigratedItem struct {
	Item  `xorm:"extends"`
	Extra string `xorm:"varchar(40) index"`
}
type InvalidItem struct {
	ID   int64  `xorm:"'id' pk autoincr"`
	Name string `xorm:"unique"`
}

func TestValidation(t *testing.T) {
	for _, c := range []Config{{Schema: "public;drop"}, {Schema: "public", Distributed: true, DistributionKey: "x);--"}} {
		if e, _, err := NewEngine(context.Background(), c); err == nil {
			e.Close()
			t.Fatal("invalid configuration accepted")
		}
	}
	var d OracleDate
	if err := d.Scan("2024-02-29 12:30:45 AD"); err != nil || !d.Valid {
		t.Fatal(err)
	}
	if err := d.Scan("2024-02-30 00:00:00 AD"); err == nil {
		t.Fatal("invalid date accepted")
	}
	if err := d.Scan("0001-01-01 00:00:00 BC"); err == nil {
		t.Fatal("BC silently accepted")
	}
}

type TypeRecord struct {
	ID        int64      `xorm:"'id' pk autoincr"`
	Amount    string     `xorm:"decimal(38,8)"`
	EventDate OracleDate `xorm:"date"`
}
