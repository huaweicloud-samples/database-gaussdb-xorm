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

测试依照相应凭证决定是否运行每种部署。`TestLive`、`TestComplex`、`TestExt*`、`TestExpansion`、`TestNativeDateReader` 和 `TestModelUpsert` 涵盖 CRUD、事务、复合主键、复杂查询、类型、批量 ID、跨 schema 元数据及模型 upsert。`TestAdvanced` 包含认证、连接池和连接失效测试。连接失效通过关闭测试本身持有的连接套接字来模拟，不需要管理员终止数据库会话。

### DATE 映射

O 模式下 `mapping_date_to_datea=on` 可将 DATE 映射为 `DATEA`，关闭映射时 DATE 可能由驱动作为 `TIMESTAMP` 返回。`OracleDate` 通过 `sql.Scanner` 读取两种表示。模型字段显式使用 `xorm:"date"`，或带约束的 DATE 标签。直接调用旧版 `OracleDate.FromDB` 的代码可改用 `Scan`。写入非空 DATE 时使用显式 `TO_DATE` 或 DATE 辅助接口。`NativeDateReads` 只负责 `DATEA` 的额外解码，普通 `TIMESTAMP` 保持驱动原有行为。测试兼容性无需修改共享库的参数。

### TLS 与数据节点检查

- `XORM_TLS_PROFILE=plaintext` 启用 `TLSRequiredRejectsPlaintext`，仅用于 `ssl=off` 的隔离端点。默认跳过该负例，开启 TLS 的服务器照常执行其他用例。证书校验用例由 `TestTLS` 单独运行。
- `XORM_VERIFY_DN_ROWS=1` 启用分布式逐 DN 行数检查。该项需要执行 `EXECUTE DIRECT` 的权限，通常由测试库的 `SYSADMIN` 提供。默认仍会检查分布键、查询计划、Coordinator 行数和跨 DN 事务。运行账号还须获准读取这些用例使用的系统目录。

运行结束后，可以另启下列只读检查。在有其他测试进程运行时先等待其结束。

```bash
XORM_VERIFY_RESIDUE=1 go test -v -count=1 -run '^TestPostRegressionInventory$' .
```

实验室 TLS、端点重启及主备测试需要各自的环境和控制流程。执行普通回归时这些用例会跳过，实库通过数只统计实际执行的叶子用例。
