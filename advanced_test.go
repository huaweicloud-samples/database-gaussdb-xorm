package gaussdbxorm

import (
	"context"
	"crypto/tls"
	"database/sql/driver"
	"errors"
	"fmt"
	"github.com/HuaweiCloudDeveloper/gaussdb-go/stdlib"
	"os"
	"runtime"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"
	"xorm.io/xorm"
)

func labConfig(t *testing.T, label string) Config {
	t.Helper()
	if os.Getenv(label+"_PASSWORD") == "" {
		t.Skip("live credentials missing")
	}
	quote := func(s string) string { return "'" + strings.NewReplacer(`\`, `\\`, `'`, `\'`).Replace(s) + "'" }
	dsn := fmt.Sprintf("host=%s port=%s dbname=%s user=%s password=%s sslmode=disable connect_timeout=3", os.Getenv(label+"_HOST"), os.Getenv(label+"_PORT"), os.Getenv(label+"_DB"), os.Getenv(label+"_USER"), quote(os.Getenv(label+"_PASSWORD")))
	schema := "public"
	if label == "DIST" {
		schema = os.Getenv("DIST_SCHEMA")
	}
	return Config{DSN: dsn, Schema: schema, Distributed: label == "DIST", DistributionKey: "id", MaxOpenConns: 8}
}
func openLab(t *testing.T, c Config) *xorm.Engine {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	e, _, err := NewEngine(ctx, c)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { e.Close() })
	return e
}
func TestAdvanced(t *testing.T) {
	for _, label := range []string{"CENTRAL", "DIST"} {
		t.Run(label, func(t *testing.T) {
			c := labConfig(t, label)
			e := openLab(t, c)
			t.Run("AuthenticationFailure", func(t *testing.T) {
				ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
				defer cancel()
				ee, _, err := NewEngine(ctx, Config{DSN: c.DSN + " password='xorm_invalid_password_731'", Schema: c.Schema, Distributed: c.Distributed, DistributionKey: "id"})
				if err == nil {
					ee.Close()
					t.Fatal("wrong password accepted")
				}
				if !strings.Contains(err.Error(), "password") && !strings.Contains(err.Error(), "authentication") {
					t.Fatalf("unexpected failure %v", err)
				}
				if err := e.Ping(); err != nil {
					t.Fatal(err)
				}
			})
			t.Run("PoolWaitTimeout", func(t *testing.T) {
				one := c
				one.MaxOpenConns = 1
				ee := openLab(t, one)
				held, err := ee.DB().Conn(context.Background())
				if err != nil {
					t.Fatal(err)
				}
				ctx, cancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
				defer cancel()
				err = ee.DB().PingContext(ctx)
				held.Close()
				if err == nil {
					t.Fatal("pool wait did not expire")
				}
				if err := ee.Ping(); err != nil {
					t.Fatal(err)
				}
				if ee.DB().Stats().InUse != 0 {
					t.Fatal("pool connection leaked")
				}
			})
			t.Run("StaleConnectionRecovery", func(t *testing.T) {
				// Inject a transport failure on our own checked-out connection.
				// Server-side termination can target a different CN or an idle
				// session without an assigned backend thread.
				one := c
				one.MaxOpenConns = 1
				ee := openLab(t, one)
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				victim, err := ee.DB().Conn(ctx)
				if err != nil {
					t.Fatal(err)
				}
				defer victim.Close()
				if err := victim.PingContext(ctx); err != nil {
					t.Fatal("connection unhealthy before fault", err)
				}
				if err := victim.Raw(func(raw any) error {
					native, ok := NativeConnection(raw)
					if !ok {
						return fmt.Errorf("unexpected driver connection %T", raw)
					}
					return native.Conn().GaussdbConn().Conn().Close()
				}); err != nil {
					t.Fatal("inject transport failure", err)
				}
				if err := victim.PingContext(ctx); !errors.Is(err, driver.ErrBadConn) || ctx.Err() != nil {
					t.Fatalf("want driver.ErrBadConn from broken transport, got %v (context: %v)", err, ctx.Err())
				}
				var value int
				if err := ee.DB().QueryRowContext(ctx, "SELECT 1").Scan(&value); err != nil || value != 1 {
					t.Fatalf("replacement connection: value=%d, err=%v", value, err)
				}
				if stats := ee.DB().Stats(); stats.InUse != 0 || stats.OpenConnections != 1 {
					t.Fatalf("unexpected pool state after recovery: %+v", stats)
				}
			})
			t.Run("TLSRequiredRejectsPlaintext", func(t *testing.T) {
				if os.Getenv("XORM_TLS_PROFILE") != "plaintext" {
					t.Skip("requires XORM_TLS_PROFILE=plaintext and an SSL-disabled endpoint")
				}
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				ee, _, err := NewEngine(ctx, Config{DSN: c.DSN + " sslmode=require", Schema: c.Schema, Distributed: c.Distributed, DistributionKey: "id"})
				if err == nil {
					ee.Close()
					t.Fatal("SSL required accepted plaintext server")
				}
				if !strings.Contains(err.Error(), "server refused TLS connection") {
					t.Fatal(err)
				}
			})
		})
	}
}
func TestTLS(t *testing.T) {
	if os.Getenv("XORM_TLS_STAGE") != "on" {
		t.Skip("run TLS controller")
	}
	for _, label := range []string{"CENTRAL", "DIST"} {
		t.Run(label, func(t *testing.T) {
			c := labConfig(t, label)
			positive := c
			positive.DSN += " sslmode=verify-full sslrootcert=" + os.Getenv("XORM_TLS_CA")
			e := openLab(t, positive)
			conn, err := e.DB().Conn(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			err = conn.Raw(func(raw any) error {
				native, ok := raw.(*stdlib.Conn)
				if !ok {
					return fmt.Errorf("unexpected driver connection")
				}
				encrypted, ok := native.Conn().GaussdbConn().Conn().(*tls.Conn)
				if !ok {
					return fmt.Errorf("connection is not TLS")
				}
				state := encrypted.ConnectionState()
				if !state.HandshakeComplete || len(state.VerifiedChains) == 0 {
					return fmt.Errorf("TLS chain not verified")
				}
				t.Logf("TLS version=%x cipher=%x verified_chains=%d", state.Version, state.CipherSuite, len(state.VerifiedChains))
				return nil
			})
			conn.Close()
			if err != nil {
				t.Fatal(err)
			}

			for _, negative := range []struct{ name, extra string }{{"UnrelatedCA", " sslmode=verify-full sslrootcert=" + os.Getenv("XORM_TLS_UNRELATED_CA")}, {"MissingCA", " sslmode=verify-full sslrootcert=/xorm/missing/ca.crt"}, {"WrongHostname", " host=localhost sslmode=verify-full sslrootcert=" + os.Getenv("XORM_TLS_CA")}} {
				t.Run(negative.name, func(t *testing.T) {
					cc := c
					cc.DSN += negative.extra
					ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
					defer cancel()
					ee, _, err := NewEngine(ctx, cc)
					if err == nil {
						ee.Close()
						t.Fatal("invalid TLS accepted")
					}
					msg := strings.ToLower(err.Error())
					if negative.name == "WrongHostname" && (!strings.Contains(msg, "certificate") || !strings.Contains(msg, "localhost")) {
						t.Fatal("not a certificate hostname failure", err)
					}
					if negative.name == "UnrelatedCA" && !strings.Contains(msg, "unknown authority") {
						t.Fatal("unexpected CA failure", err)
					}
					if err := e.Ping(); err != nil {
						t.Fatal("positive control", err)
					}
				})
			}
		})
	}
}
func TestPerformance(t *testing.T) {
	if os.Getenv("XORM_PERF") != "1" {
		t.Skip("set XORM_PERF=1")
	}
	for _, label := range []string{"CENTRAL", "DIST"} {
		t.Run(label, func(t *testing.T) {
			c := labConfig(t, label)
			c.MaxOpenConns = 16
			e := openLab(t, c)
			table := c.Schema + fmt.Sprintf(".xorm_perf_%d", time.Now().UnixNano())
			if err := e.Table(table).Sync2(new(Item)); err != nil {
				t.Fatal(err)
			}
			defer e.Exec("DROP TABLE " + e.Quote(table))
			rows := make([]Item, 1000)
			for i := range rows {
				rows[i] = Item{Name: fmt.Sprintf("item_%d", i), Value: int64(i)}
			}
			start := time.Now()
			if n, err := e.Table(table).Insert(&rows); err != nil || n != 1000 {
				t.Fatalf("bulk n=%d %v", n, err)
			}
			t.Logf("bulk rows=1000 duration_ms=%.3f", float64(time.Since(start).Microseconds())/1000)
			for _, concurrency := range []int{1, 10, 50} {
				for run := 1; run <= 3; run++ {
					var wg sync.WaitGroup
					var mu sync.Mutex
					latencies := make([]float64, 0, 200)
					failures := 0
					start = time.Now()
					for worker := 0; worker < concurrency; worker++ {
						wg.Add(1)
						go func(worker int) {
							defer wg.Done()
							for i := worker; i < 200; i += concurrency {
								begin := time.Now()
								var got Item
								ok, err := e.Table(table).Where("name=?", rows[i%1000].Name).Get(&got)
								ms := float64(time.Since(begin).Microseconds()) / 1000
								mu.Lock()
								latencies = append(latencies, ms)
								if err != nil || !ok {
									failures++
								}
								mu.Unlock()
							}
						}(worker)
					}
					wg.Wait()
					elapsed := time.Since(start)
					sort.Float64s(latencies)
					percentile := func(p float64) float64 { return latencies[int(p*float64(len(latencies)-1))] }
					var mem runtime.MemStats
					runtime.ReadMemStats(&mem)
					t.Logf("concurrency=%d run=%d queries=%d failures=%d qps=%.2f p50_ms=%.3f p95_ms=%.3f p99_ms=%.3f open=%d inuse=%d heap_mb=%.2f", concurrency, run, len(latencies), failures, 200/elapsed.Seconds(), percentile(.5), percentile(.95), percentile(.99), e.DB().Stats().OpenConnections, e.DB().Stats().InUse, float64(mem.HeapAlloc)/1024/1024)
					if failures > 0 {
						t.Fatal("performance queries failed")
					}
				}
			}
		})
	}
}

func TestSoak(t *testing.T) {
	if os.Getenv("XORM_SOAK") != "1" {
		t.Skip("set XORM_SOAK=1")
	}
	for _, label := range []string{"CENTRAL", "DIST"} {
		t.Run(label, func(t *testing.T) {
			c := labConfig(t, label)
			c.MaxOpenConns = 16
			e := openLab(t, c)
			table := c.Schema + fmt.Sprintf(".xorm_soak_%d", time.Now().UnixNano())
			if err := e.Table(table).Sync2(new(Item)); err != nil {
				t.Fatal(err)
			}
			defer e.Exec("DROP TABLE " + e.Quote(table))
			sample := Item{Name: "soak", Value: 42}
			if _, err := e.Table(table).Insert(&sample); err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
			defer cancel()
			var wg sync.WaitGroup
			var mu sync.Mutex
			successes, failures := 0, 0
			for i := 0; i < 16; i++ {
				wg.Add(1)
				go func() {
					defer wg.Done()
					for ctx.Err() == nil {
						var row Item
						ok, err := e.Table(table).ID(sample.ID).Get(&row)
						mu.Lock()
						if err != nil || !ok || row.Value != 42 {
							failures++
						} else {
							successes++
						}
						mu.Unlock()
					}
				}()
			}
			ticker := time.NewTicker(10 * time.Second)
			defer ticker.Stop()
			for ctx.Err() == nil {
				select {
				case <-ctx.Done():
				case <-ticker.C:
					mu.Lock()
					t.Logf("progress label=%s success=%d failures=%d open=%d inuse=%d", label, successes, failures, e.DB().Stats().OpenConnections, e.DB().Stats().InUse)
					mu.Unlock()
				}
			}
			wg.Wait()
			stats := e.DB().Stats()
			t.Logf("soak seconds=60 workers=16 successes=%d failures=%d open=%d inuse=%d", successes, failures, stats.OpenConnections, stats.InUse)
			if failures != 0 || stats.InUse != 0 || stats.OpenConnections > 16 {
				t.Fatal("soak failure or connection leak")
			}
		})
	}
}
