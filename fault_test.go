package gaussdbxorm

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"
	"xorm.io/xorm"
)

func controllerStage(t *testing.T, stage string) {
	t.Helper()
	dir := os.Getenv("XORM_CONTROL_DIR")
	if dir == "" {
		t.Fatal("controller directory missing")
	}
	if err := os.WriteFile(filepath.Join(dir, stage+".ready"), []byte("ready"), 0600); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(75 * time.Second)
	for time.Now().Before(deadline) {
		if _, err := os.Stat(filepath.Join(dir, stage+".done")); err == nil {
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatal("controller timeout " + stage)
}
func TestEndpointRestart(t *testing.T) {
	label := os.Getenv("XORM_FAULT_LABEL")
	if label == "" {
		t.Skip("run restart controller")
	}
	c := labConfig(t, label)
	e := openLab(t, c)
	table := c.Schema + fmt.Sprintf(".xorm_fault_%d", time.Now().UnixNano())
	if err := e.Table(table).Sync2(new(Item)); err != nil {
		t.Fatal(err)
	}
	defer e.Exec("DROP TABLE " + e.Quote(table))
	if _, err := e.Table(table).Insert(&Item{Name: "committed"}); err != nil {
		t.Fatal(err)
	}
	session := e.NewSession()
	defer session.Close()
	if err := session.Begin(); err != nil {
		t.Fatal(err)
	}
	if _, err := session.Table(table).Insert(&Item{Name: "uncommitted"}); err != nil {
		t.Fatal(err)
	}
	controllerStage(t, "restart")
	if err := session.Commit(); err == nil {
		t.Fatal("interrupted transaction falsely reported commit success")
	}
	// New physical connections must replace connections invalidated by restart.
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := e.DB().PingContext(ctx); err != nil {
		t.Fatal("existing pool did not recover", err)
	}
	n, err := e.Table(table).Where("name=?", "uncommitted").Count()
	if err != nil || n != 0 {
		t.Fatalf("transaction replay/residue n=%d %v", n, err)
	}
	n, err = e.Table(table).Where("name=?", "committed").Count()
	if err != nil || n != 1 {
		t.Fatalf("committed data lost n=%d %v", n, err)
	}
	if _, err := e.Table(table).Insert(&Item{Name: "after_restart"}); err != nil {
		t.Fatal(err)
	}
	t.Log("Interrupted transaction failed; no automatic replay; committed data preserved; original pool resumed writes")
}
func TestHA(t *testing.T) {
	if os.Getenv("HA_PASSWORD") == "" {
		t.Skip("run isolated HA controller")
	}
	dsn := fmt.Sprintf("host=127.0.0.1,127.0.0.1 port=55562,55572 dbname=xorm_ha user=xorm_ha_user password='%s' sslmode=disable connect_timeout=3 target_session_attrs=read-write", os.Getenv("HA_PASSWORD"))
	c := Config{DSN: dsn, Schema: "public", MaxOpenConns: 4}
	e := openLab(t, c)
	table := fmt.Sprintf("public.xorm_ha_%d", time.Now().UnixNano())
	if err := e.Table(table).Sync2(new(Item)); err != nil {
		t.Fatal(err)
	}
	current := e
	defer func() { current.Exec("DROP TABLE " + current.Quote(table)) }()
	if _, err := e.Table(table).Insert(&Item{Name: "initial_commit", Value: 1}); err != nil {
		t.Fatal(err)
	}
	txn := func(engine *xorm.Engine, stage, marker string) *xorm.Engine {
		s := engine.NewSession()
		defer s.Close()
		if err := s.Begin(); err != nil {
			t.Fatal(err)
		}
		if _, err := s.Table(table).Insert(&Item{Name: marker, Value: 99}); err != nil {
			t.Fatal(err)
		}
		controllerStage(t, stage)
		if err := s.Commit(); err == nil {
			t.Fatal("interrupted HA transaction reported success")
		}
		next := openLab(t, c)
		var port int
		if err := next.DB().QueryRow("SELECT inet_server_port()").Scan(&port); err != nil {
			t.Fatal(err)
		}
		expected := 55572
		if stage == "failover" {
			expected = 55562
		}
		if port != expected {
			t.Fatalf("wrong primary port=%d expected=%d", port, expected)
		}
		n, err := next.Table(table).Where("name=?", marker).Count()
		if err != nil || n != 0 {
			t.Fatalf("HA automatic replay n=%d %v", n, err)
		}
		n, err = next.Table(table).Where("name=?", "initial_commit").Count()
		if err != nil || n != 1 {
			t.Fatalf("initial commit lost n=%d %v", n, err)
		}
		if _, err := next.Table(table).Insert(&Item{Name: stage + "_commit"}); err != nil {
			t.Fatal(err)
		}
		t.Logf("%s selected writable port=%d; interrupted txn failed; committed row survived", stage, port)
		return next
	}
	current = txn(e, "switchover", "interrupted_switchover")
	current = txn(current, "failover", "interrupted_failover")
	if n, err := current.Table(table).Where("name=?", "switchover_commit").Count(); err != nil || n != 1 {
		t.Fatalf("commit lost on failover n=%d %v", n, err)
	}
}
