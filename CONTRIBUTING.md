# 贡献指南

1. 通过 Issue 描述改动目标、影响的部署形态和可复现步骤。移除密码、完整 DSN、私钥和客户数据。
2. Fork 仓库，从 `main` 创建分支。保持 Go 代码经 `gofmt` 格式化，运行 `go vet ./...`、`go test -race ./...` 和 `./deploy/build.sh`。
3. 每个提交都应使用 `git commit -s` 添加 `Signed-off-by`，并使用自己的 Git 作者姓名和邮箱。签署表示你依照 [Developer Certificate of Origin](https://developercertificate.org/) 确认有权提交这项贡献。
4. 向 `main` 发起 PR，关联 Issue 并说明验证范围。数据库适配改动应说明对集中式 A 和分布式 ORA 的验证情况。
5. 根据 CI 和评审结果修订。合入遵守目标分支要求的检查及审批。

请同时遵守 [行为准则](CODE_OF_CONDUCT.md)。
