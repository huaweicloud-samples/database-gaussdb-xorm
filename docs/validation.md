# 测试说明

## CI 验证

`ci` 执行 Go 静态检查、无凭证测试、Markdown lint、密钥扫描和 `deploy/build.sh` 的语法与构建验证。实库用例在缺少测试凭证时会明确跳过。

## 实库验证

使用与生产隔离的测试库。测试会创建表、索引和临时 schema，并执行并发事务、锁和迁移场景。账号需要创建和删除这些测试对象的权限。集中式账号需能访问 `public`，分布式测试通过 `DIST_SCHEMA` 指定已有 schema。

| 部署 | 环境变量 |
| --- | --- |
| 集中式 A | `CENTRAL_HOST`、`CENTRAL_PORT`、`CENTRAL_DB`、`CENTRAL_USER`、`CENTRAL_PASSWORD` |
| 分布式 ORA | `DIST_HOST`、`DIST_PORT`、`DIST_DB`、`DIST_USER`、`DIST_PASSWORD`、`DIST_SCHEMA` |

通过安全的本地环境注入实际值。普通实库用例使用 `sslmode=disable`，应在允许明文连接的隔离网络运行。

```bash
go test -race -v -count=1 -timeout=5m ./...
```

测试依照相应凭证决定是否运行每种部署。`TestLive`、`TestComplex`、`TestExt*`、`TestExpansion`、`TestNativeDateReader` 和 `TestModelUpsert` 涵盖 CRUD、事务、复合主键、复杂查询、类型、批量 ID、跨 schema 元数据及模型 upsert。`TestAdvanced` 包含认证、连接池、连接失效和明文 TLS 拒绝测试。

运行结束后，可以另启下列只读检查。在有其他测试进程运行时先等待其结束。

```bash
XORM_VERIFY_RESIDUE=1 go test -v -count=1 -run '^TestPostRegressionInventory$' .
```

实验室 TLS、端点重启及主备测试需要各自的环境和控制流程。执行普通回归时这些用例会跳过，实库通过数只统计实际执行的叶子用例。
