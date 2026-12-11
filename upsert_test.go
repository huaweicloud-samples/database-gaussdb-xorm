package gaussdbxorm

import (
	"context"
	"testing"
	"time"
)

type UpsertRow struct {
	ID    int64  `xorm:"'id' pk unique(business)"`
	Name  string `xorm:"varchar(50) unique(business)"`
	Value int64
	At    *time.Time `xorm:"date null"`
}

func TestModelUpsert(t *testing.T) {
	for _, label := range []string{"CENTRAL", "DIST"} {
		t.Run(label, func(t *testing.T) {
			c := labConfig(t, label)
			c.NativeDateReads = true
			e := openLab(t, c)
			table := extTable(t, e, c.Schema, "xorm_upsert", new(UpsertRow))
			ctx := context.Background()
			when := time.Date(2024, 2, 29, 12, 34, 56, 0, time.UTC)
			rows := []UpsertRow{{ID: 1, Name: "first", Value: 10, At: &when}, {ID: 2, Name: "second", Value: 20}}
			if n, err := UpsertModels(ctx, e, table, rows, []string{"id"}, []string{"value", "at"}); err != nil || n != 2 {
				t.Fatalf("insert %d %v", n, err)
			}
			rows[0].Value = 42
			if n, err := UpsertModels(ctx, e, table, rows[:1], []string{"id"}, []string{"value"}); err != nil || n != 1 {
				t.Fatalf("update %d %v", n, err)
			}
			var got UpsertRow
			got = UpsertRow{}
			if ok, err := e.Table(table).ID(1).Get(&got); err != nil || !ok || got.Value != 42 || got.At == nil || !got.At.Equal(when) {
				t.Fatalf("read %+v %v", got, err)
			}
			if _, err := UpsertModels(ctx, e, table, []UpsertRow{{ID: 1, Name: "different", Value: 99}}, []string{"id"}, nil); err != nil {
				t.Fatal(err)
			}
			got = UpsertRow{}
			if ok, err := e.Table(table).ID(1).Get(&got); err != nil || !ok || got.Value != 42 {
				t.Fatalf("targeted ignore changed row %v", err)
			}
			bad := []UpsertRow{{ID: 3, Name: "new"}, {ID: 1, Name: "alternate key conflict"}}
			_, err := UpsertModels(ctx, e, table, bad, []string{"id", "name"}, []string{"value"})
			requireSQLState(t, err, "23505")
			if extCount(t, e, table, "id=?", 3) != 0 {
				t.Fatal("partial batch committed")
			}
			dup := []UpsertRow{{ID: 1, Name: "first", Value: 100}, {ID: 1, Name: "first", Value: 200}}
			if _, err := UpsertModels(ctx, e, table, dup, []string{"id"}, []string{"value"}); err == nil {
				t.Fatal("duplicate source accepted")
			}
			got = UpsertRow{}
			if ok, err := e.Table(table).ID(1).Get(&got); err != nil || !ok || got.Value != 42 {
				t.Fatal("duplicate rollback failed")
			}
			if _, err := UpsertModels(ctx, e, table, rows, []string{"value"}, nil); err == nil {
				t.Fatal("nonunique conflict target accepted")
			}
			if _, err := UpsertModels(ctx, e, table, rows, []string{"id"}, []string{"id"}); err == nil {
				t.Fatal("updating conflict key accepted")
			}
			cancelled, cancel := context.WithCancel(ctx)
			cancel()
			if _, err := UpsertModels(cancelled, e, table, rows, []string{"id"}, []string{"value"}); err == nil {
				t.Fatal("cancelled upsert succeeded")
			}
		})
	}
}
