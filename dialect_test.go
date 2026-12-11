package gaussdbxorm

import "testing"

func TestDDLStatementBoundary(t *testing.T) {
	for _, statement := range []string{
		`CREATE TABLE "t" ("name" varchar(20) DEFAULT 'a;b')`,
		`CREATE TABLE "t;quoted" ("name" varchar(20) DEFAULT 'a'';b')`,
		`CREATE TABLE "t" ("a"";b" varchar(20))`,
	} {
		sql := statement + "; COMMENT ON TABLE t IS 'after;ddl'"
		if end := firstStatementEnd(sql); end != len(statement) {
			t.Fatalf("DDL boundary %d, expected %d: %s", end, len(statement), sql)
		}
	}
	if firstStatementEnd(`SELECT 'a;b'`) != -1 {
		t.Fatal("literal semicolon treated as statement delimiter")
	}
}
