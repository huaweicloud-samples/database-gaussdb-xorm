# GaussDB XORM 适配套件

[![CI](https://github.com/huaweicloud-samples/database-gaussdb-xorm/actions/workflows/ci.yml/badge.svg)](.github/workflows/ci.yml)
[![License: MIT-0](https://img.shields.io/badge/License-MIT--0-blue.svg)](LICENSE)

本套件为使用 XORM 的 Go 应用提供华为云 GaussDB 接入。适配层复用 XORM 的 PostgreSQL 方言，经由 `database/sql` 和官方 `gaussdb-go` 驱动连接数据库。已验证集中式 A 模式和分布式 ORA 模式。

## 架构

```text
Go 应用 → XORM → GaussDB 适配层 → database/sql → gaussdb-go → GaussDB
```

适配层负责分布式建表语句、表和列元数据以及 DATE 转换。辅助 API 提供事务内逐行 ID 回填、DATE 读写和模型 upsert。源码、连接验证示例和兼容性测试随套件提供。

## 前置条件

- Go 1.25+。XORM 固定为 v1.4.3，驱动依赖见 [go.mod](go.mod)。
- 已有 GaussDB 实例、账号和 schema，应用能够访问数据库端口。仅验证连接时需要连库和查询系统目录的权限。建表或运行实库测试还需要相应 DDL 权限。
- 连接参数由环境注入。使用 `verify-full` 时需配置信任的 CA 和对应的数据库主机名。

## 部署与验证

克隆仓库后，在仓库根目录构建连接检查程序。

```bash
git clone https://github.com/huaweicloud-samples/database-gaussdb-xorm.git
cd database-gaussdb-xorm
./deploy/build.sh
```

设置 `GAUSSDB_DSN` 和 `GAUSSDB_SCHEMA`，然后执行 `./bin/gaussdb-xorm-check`。DSN 使用驱动支持的 `host`、`port`、`dbname`、`user`、`password` 和 `sslmode` 等字段。分布式连接另外设置 `GAUSSDB_DISTRIBUTED=true`。成功时输出 `Connected`、兼容模式和数据节点数。示例执行连接和目录查询，无需预建业务表。

应用引用路径为 `github.com/huaweicloud-samples/database-gaussdb-xorm`。从应用目录执行以下命令获取默认分支上的模块。

```bash
go get github.com/huaweicloud-samples/database-gaussdb-xorm@main
```

创建引擎时显式指定已存在的 schema。以下片段放在应用函数中，`ctx` 由调用方提供。

```go
import (
    "os"

    gaussdbxorm "github.com/huaweicloud-samples/database-gaussdb-xorm"
)
```

```go
engine, _, err := gaussdbxorm.NewEngine(ctx, gaussdbxorm.Config{
    DSN:             os.Getenv("GAUSSDB_DSN"),
    Schema:          os.Getenv("GAUSSDB_SCHEMA"),
    Distributed:     os.Getenv("GAUSSDB_DISTRIBUTED") == "true",
    DistributionKey: "id",
})
if err != nil {
    return err
}
defer engine.Close()
```

连接示例见 [examples/basic/main.go](examples/basic/main.go)。使用 `Sync2` 或执行 CRUD 时，可通过 `engine.Table("schema.table")` 指定表。若模型要使用 `id` 列，将 `ID` 字段显式标记为 `xorm:"'id' pk autoincr"`。

```bash
go vet ./...
go test -race ./...
```

CI 在无数据库凭证的环境运行本地检查。实库验证方式、权限和测试范围见 [测试说明](docs/validation.md)。

## 兼容边界

- **分布式表**：主键和唯一索引必须包含分布键。更新语句的 `SET` 列需排除分布键。外键支持和行锁语句需结合目标部署验证。
- **ID 回填**：原生批量 `Insert` 不保证逐行回填。`InsertWithIDs` 在一个事务内逐行读取 `RETURNING`，失败时恢复模型原有 ID。
- **日期和时间**：使用 `InsertWithDates`、`GetWithDates` 和 `UpdateWithDates` 处理 DATE。模型用 `OracleDate` 可直接读回 `DATEA` 或映射成 `TIMESTAMP` 的 DATE，无需调整 `mapping_date_to_datea`。模型用 `time.Time` 时，`NativeDateReads` 可选开启以解码 `DATEA`，映射成 `TIMESTAMP` 时由驱动直接解码。需要微秒精度时使用 `timestamp(6)` 或 `timestampz`。
- **迁移和元数据**：`Sync2` 已覆盖建表、新增列和索引、VARCHAR 扩宽。收窄和删列请使用显式迁移。元数据支持指定 schema 查询。
- **运维**：实验验证包含 TLS、端点重启及集中式主备切换。分布式死锁验证覆盖超时退出和恢复。多 CN 切换、分布式主动死锁检测和完整扩展协议仍待验收。

## 清理

程序退出时关闭引擎，移除本地构建产物 `bin/gaussdb-xorm-check`。连接验证不会创建数据库对象或云资源。实库测试需要使用专用数据库，测试退出后核对发生异常时可能残留的 `xorm_*` 对象。

## 贡献与反馈

欢迎提交脱敏问题和 PR。提交前阅读 [贡献指南](CONTRIBUTING.md) 和 [行为准则](CODE_OF_CONDUCT.md)。

## 许可证

适配套件采用 [MIT-0](LICENSE)。改编的 XORM 代码保留原有版权与许可条款，详见 [第三方许可](THIRD_PARTY_LICENSES.md)。
