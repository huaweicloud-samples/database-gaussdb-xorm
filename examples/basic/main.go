package main

import (
	"context"
	"fmt"
	adapter "github.com/huaweicloud-samples/database-gaussdb-xorm"
	"os"
	"time"
)

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	distributed := os.Getenv("GAUSSDB_DISTRIBUTED") == "true"
	e, env, err := adapter.NewEngine(ctx, adapter.Config{DSN: os.Getenv("GAUSSDB_DSN"), Schema: os.Getenv("GAUSSDB_SCHEMA"), Distributed: distributed, DistributionKey: "id"})
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	defer e.Close()
	fmt.Printf("Connected: %s; compatibility=%s; DNs=%d\n", env.Version, env.Compatibility, env.DataNodes)
	// Use e.Table("schema.table").Insert/Get/Find/Update/Delete for application models.
}
