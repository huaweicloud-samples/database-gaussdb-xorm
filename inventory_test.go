package gaussdbxorm

import (
	"os"
	"testing"
)

// Run separately after every regression process has finished; other runs may
// legitimately have xorm_* tables while they are active.
func TestPostRegressionInventory(t *testing.T) {
	if os.Getenv("XORM_VERIFY_RESIDUE") != "1" {
		t.Skip("post-regression inspection only")
	}
	for _, label := range []string{"CENTRAL", "DIST"} {
		t.Run(label, func(t *testing.T) {
			c := labConfig(t, label)
			e := openLab(t, c)
			objects, err := e.QueryString("SELECT c.relname,c.relkind FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname=? AND left(c.relname,5)='xorm_' ORDER BY c.relname", c.Schema)
			if err != nil {
				t.Fatal(err)
			}
			if len(objects) != 0 {
				t.Fatalf("residual test objects: %+v", objects)
			}
			schemas, err := e.QueryString("SELECT nspname FROM pg_namespace WHERE left(nspname,12)='xorm_schema_'")
			if err != nil || len(schemas) != 0 {
				t.Fatalf("residual test schemas: %+v %v", schemas, err)
			}
			t.Logf("schema=%s: zero xorm_* tables/indexes/sequences/views", c.Schema)
		})
	}
}
