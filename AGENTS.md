# AGENTS.md

## 技术栈

- Go 1.27（module `mizuki/project/mysql-proxy-server`）
- MySQL 协议服务端：go-mysql-org/go-mysql v1.16.0
- 后端驱动：kingbase-go-driver v1.0.0（人大金仓，PG 协议系）、lib/pq v1.12.3（postgres）
- SQL 构建：jmoiron/sqlx v1.4.0；CLI：cobra；本地框架依赖 go-frame（见下方 Gotchas）
- 测试：`testing` 标准库（仅 logic 包单测）

## 常用命令

```bash
go test ./logic/          # 单元测试（Windows 原生可跑，改完必跑）
GOOS=linux go build ./... # 完整构建（kingbase 驱动仅支持 linux，Windows 原生构建必然失败）
GOOS=linux go vet ./...   # 类型检查（同样需要 GOOS=linux）
gofmt -w logic/           # 格式化（仓库磁盘文件为 LF）
```

运行（linux）：`./mysql-proxy-server --logger.level=debug --data_path=./data.json`；`./mysql-proxy-server test` 跑内置连通性示例。

## 约定与边界

**架构不变量（改 handler.go / db_config.go / backend.go 前必须理解）：**

- **会话单连接绑定**：每个客户端连接在 `OpenDBConnection` 里显式 `db.Conn()` 取一条 `*sql.Conn` 独占到断开（`Target.DBConn` → `sessionState.conn`），所有 DB 调用必须走它，禁止改回从连接池取连接——否则后端断线静默重连会造成"commit 返回 OK 但事务已丢"
- **"金仓不能答的由代理模拟，其余透传"**：`select @@xxx`/`version()`/`last_insert_id()` 走 `sessionVars`/`fakeSelectResult` 模拟；业务 SQL 一律透传
- **自增 id 回填**：INSERT 由代理追加 `RETURNING "<pk>"` 取自增 id（不走驱动 `LastInsertId`，金仓 bigint 有缺陷）；pk 探测结果按会话缓存，information_schema 失败整体停用（`pkDisabled`）
- **占位符**：客户端永远发 `?`，仅 kingbase/postgres 后端改写为 `$N`，必须经 `scanPlaceholders`（跳过引号/注释；`--` 需跟空白才视为注释，`#` 注释替换为空白——MySQL 语义对齐）
- **SET 命令**：autocommit 真实映射后端事务、隔离级别映射 `default_transaction_isolation`，其余 SET 吞掉并应答 OK，禁止向金仓透传任意 SET

**禁止事项：**

- 禁止运行 `go mod tidy`（go.work 引用本地 go-frame，会破坏依赖）
- 禁止把密码写入日志/异常信息：DSN 值必须经 `dsnQuoteValue` 转义，日志输出用 `maskedTarget` 脱敏
- 禁止引入 go-core-kit 依赖（已迁移至 `github.com/example/go-frame/pkg/...`，注意 `pkg/` 前缀）
- 禁止在 handler 中 panic 处理 SQL 错误——错误经 `logkit.Error` 记录后 return，由协议层转 ERR 包

**代码风格：** 注释与日志用中文，与现有文件一致；导入分组 stdlib 在前；错误日志格式 `logkit.Error(h.Title + " xxx error 【" + sql + "】" + err.Error())`。

## 完成前（验证步骤）

1. `gofmt -l logic/` 无输出
2. `go test ./logic/ -count=1` 全过
3. `GOOS=linux go build ./... && GOOS=linux go vet ./...` 零报错
4. 改动协议行为（模拟应答、SET 映射、占位符规则）时同步更新 README「代理模拟的会话行为」/「已知限制」两节

## 项目结构

```
main.go                  cobra 入口（run / test 子命令），加载 data.json
logic/backend.go         监听器 + 每连接一个 goroutine（会话建立、认证、连接生命周期）
logic/handler.go         核心：协议 Handler、SQL 路由、事务/SET 映射、占位符改写、RETURNING 回填、模拟查询
logic/db_config.go       配置结构体、DSN 构建、会话连接获取
logic/client.go          内置连通性示例（test 子命令用，非生产代码）
logic/sql_rewrite_test.go 占位符/注释/autocommit 解析单测
data.json                代理配置：监听端口/账号 → 金仓目标
kingbase_sample/         金仓驱动官方示例（.go.txt，仅参考）
dist/                    构建产物与部署脚本
```

## 注意事项（Gotchas）

- **平台限制**：kingbase-go-driver 在 Windows 原生不可编译——build/vet 必须 `GOOS=linux`；但 `go test ./logic/` 在 Windows 原生可跑（logic 包不触发驱动编译）
- **go.work**：引用本地 `../../scaffold/go-frame`（`github.com/example/go-frame`），没有网络拉取；`go mod tidy` 不可用
- **行尾**：仓库 `core.autocrlf=true`，磁盘保持 LF；gofmt 会对 CRLF 文件整文件报 diff，用 `gofmt -w` 归一
- **事务语义**：事务中的 `BEGIN` 需先补 `commit`（MySQL 隐式提交，PG 系只会 WARNING）；`read uncommitted` 需降级为 `read committed`
- **多远程**：git 有 origin(GitHub)/gitee/atom 三个远程，推送前确认目标
- 配置文件 `data.json` 里 host.username/password 是**客户端登录代理**的凭据（单账号），target.* 才是金仓连接信息

## Agent Rules

### Core Rules

- Always re-read the target file immediately before making any edit. Never rely on previously cached or summarized content when modifying code.
- Make only the minimal changes explicitly requested. Do not refactor, optimize, or modify unrelated code.
- Follow existing project conventions for naming, formatting, and architecture.

### PowerShell Encoding Rules

- Save all `.ps1` scripts as **UTF-8 with BOM**.
- Write Go source files (.go) as **UTF-8 without BOM** — `[System.IO.File]::WriteAllText($path, $content, [System.Text.UTF8Encoding]::new($false))`.
- Never use `Set-Content` or `Out-File` for .go files — they may emit UTF-16 or BOM-mangled output.
- When reading .go files into variables for editing, use `Get-Content -Raw -Encoding UTF8`.
- Include `[Console]::OutputEncoding = [System.Text.Encoding]::UTF8` at the top of every .ps1 script.
- **Inline commands** (bash tool): every command that produces text output must start with `[Console]::OutputEncoding = [System.Text.Encoding]::UTF8;` — a new PowerShell process defaults to gb2312 (CP936), which garbles UTF-8-decoded output.
- Prefer `pwsh`; if using `powershell.exe`, prepend UTF-8 encoding via `-Command`.
- Use `Out-File -Append -Encoding UTF8` instead of `>>` redirection.
