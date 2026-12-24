package gaussdbxorm

import (
	"context"
	"testing"
	"time"
)

func TestNativeDateReader(t *testing.T) {
	for _, label := range []string{"CENTRAL", "DIST"} {
		t.Run(label, func(t *testing.T) {
			c := labConfig(t, label)
			c.NativeDateReads = true
			e := openLab(t, c)
			table := extTable(t, e, c.Schema, "xorm_native_date", new(ExpandedTimeDate))
			when := time.Date(2024, 2, 29, 12, 34, 56, 0, time.UTC)
			row := ExpandedTimeDate{Name: "native", At: when}
			if _, err := InsertWithDates(context.Background(), e, table, &row); err != nil {
				t.Fatal(err)
			}
			var got ExpandedTimeDate
			if ok, err := e.Table(table).ID(row.ID).Get(&got); err != nil || !ok || !got.At.Equal(when) {
				t.Fatalf("native Get=%+v %v", got, err)
			}
			var custom struct {
				At OracleDate `xorm:"date"`
			}
			if ok, err := e.Table(table).Where("id=?", row.ID).Get(&custom); err != nil || !ok || !custom.At.Valid || !custom.At.Time.Equal(when) {
				t.Fatalf("native reader with OracleDate: %+v, %v", custom, err)
			}
			var found []ExpandedTimeDate
			if err := e.Table(table).Find(&found); err != nil || len(found) != 1 || !found[0].At.Equal(when) {
				t.Fatalf("native Find=%+v %v", found, err)
			}
			q := "SELECT at FROM " + e.Quote(table) + " WHERE id=$1"
			stmt, err := e.DB().PrepareContext(context.Background(), q)
			if err != nil {
				t.Fatal(err)
			}
			defer stmt.Close()
			var value time.Time
			if err := stmt.QueryRow(row.ID).Scan(&value); err != nil || !value.Equal(when) {
				t.Fatalf("prepared=%v %v", value, err)
			}
			var text string
			if err := e.DB().QueryRow("SELECT '2024-02-29 12:34:56 AD'::text").Scan(&text); err != nil || text != "2024-02-29 12:34:56 AD" {
				t.Fatalf("text changed %q %v", text, err)
			}
			var nullable *time.Time
			if err := e.DB().QueryRow("SELECT CAST(NULL AS DATE)").Scan(&nullable); err != nil || nullable != nil {
				t.Fatalf("NULL=%v %v", nullable, err)
			}
			conn, err := e.DB().Conn(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Close()
			if err := conn.Raw(func(raw any) error {
				if _, ok := NativeConnection(raw); !ok {
					t.Fatal("native unwrap failed")
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
		})
	}
}
