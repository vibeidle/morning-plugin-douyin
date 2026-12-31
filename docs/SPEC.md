+++
role = "spec"
project = "morning-plugin-douyin"
version = "v4-guide-aligned"
status = "active"
tier = "standard"
door = "one-way"
scope = ["morning-check-tasks-fix", "morning-channel-self-icon", "douyin-engine-core", "douyin-imapi-client", "sqlite-store", "media-decrypt-cache", "morning-companion-plugin", "cross-platform-ipc-proxy-updater", "dual-track-release"]

[auth]
push = false
release_tag = false
touch_real_data = false
+++

# `morning-plugin-douyin`（`douyin-engine`）技术规格说明书（SPEC v4）

> **修订记录**：v2 吸收第 1 轮全部 11 条 `Must-Fix`（M1–M11）与 5 条 `Recommendation`（R1–R5）；v3 吸收第 2 轮全部 5 条 `Must-Fix`（N1–N5）与 5 条 `Recommendation`（R-a–R-e），并按维护者决策将品牌图标改为 **方案 B（Channel 协议自带可选 `icon`，`morning` 主仓不存放第三方平台商标图标）**；v4 全量对齐 `docs/plugins/channel-engine-guide.md` 与 `docs/plugins/authoring.md` §5.4 托管服务规范：模块名切换为 `github.com/vibeidle/morning-plugin-douyin`，二进制更名为 `douyin-engine`（`daemon` / `ctl ...` / `version`），引入跨平台锁与控制 IPC（Unix `control.sock` / Windows Named Pipe）、默认系统代理、自更新器、受管 `stdin` EOF 防孤儿退出与双轨 GitHub Release / `manifests` 分支发布流水线。

---

## 一、现状问题与一手探针事实

### 1.1 参考项目 `douyin-chat-export` 的局限（为何仅复用协议思路、不复用源码/进程）
对 `github.com/TeamBreakerr/douyin-chat-export` 只读取证后确认：
1. **强绑浏览器与离线批处理形态**：Python + Playwright + 620MB Chromium，靠 CSS Modules 类名滚动枚举会话（同名冲突、`web_scraper.py:548-749`），单聊每次清空 `IndexedDB` 并重载整页拦请求偷 `short_id`（`web_scraper.py:1170-1282`），无实时增量、无按需翻页、无 Channel 协议接入。
2. **协议误判与建模缺陷**：把消息 `f11`（实为变更毫秒时间戳 `version`）误当作 `is_recalled` 布尔标记（`web_scraper.py:1543`）；`upsert_conversation` 从未写入 `conv_type` 与 `participant_uids`（`web_scraper.py:1114`）；`users` 表未持久化 `sec_uid`。
3. **许可文件瑕疵**：根目录无独立 `LICENSE` 文件（仅 `README.md:412` 写 MIT），直接拷贝源码存在合规风险。

### 1.2 纯 Go 无浏览器可行性探针一手实测（2026-12-27，`cmd/probe/main.go`）

使用真实 Cookie（零浏览器、零 `a_bogus`/`secsdk` 签名，纯 Go `net/http`）完成两轮只读实测：

| 验证项 | 接口与协议 | 一手实测结果 | 对架构与 Schema 的决定性结论 |
|---|---|---|---|
| **自身身份与探活** | `GET www.douyin.com/aweme/v1/web/user/profile/self/?device_platform=webapp&aid=6383` | `HTTP 200`, `status_code=0`, 返回 `uid`、`sec_uid`、`nickname`、`unique_id` | 服务端真实验活可行，无需浏览器。 |
| **Cookie 生命周期与刷新** | 解析 `sid_guard` + 观测 `profile/self` 与 `/chat` 响应头 | `sid_guard` 有效期 **60 天**；`profile/self` 无 `Set-Cookie`，`/chat` 仅刷新 `ttwid`/`enter_pc_once`，**不刷新 `sessionid`** | `sessionid` 无法纯 HTTP 无感续期；需持久化 CookieJar 吸收 `ttwid` 轮换 + `sid_guard` 到期预警 + 支持热更新。 |
| **用户收件箱流（M11.1）** | `POST imapi.douyin.com/v1/message/get_by_user`（`cmd=200`, `inbox=0` 与 `inbox=2`） | `inbox=0` 扫至 `has_more=0`（5 页 / 1 条，`2026-07-14`）；`inbox=2` 扫至 `has_more=0`（5 页 / 383 条，覆盖 32 会话：31 单聊 + 1 群聊，`2025-12-28..2026-07-14`）；每条记录自带 `conv_id(f1)`、`conv_type(f2)`、`short_id(f5)`、`sender_sec_uid(f14)` | **无需 DOM 爬虫与清缓存偷 `short_id`**；但见下行 M11.3，`cmd=200` 不能直接写入可见时间线。 |
| **`cmd=301` vs `cmd=200` 完整性比对（M11.3）** | `POST imapi.douyin.com/v1/message/get_by_conversation`（`cmd=301`） | 24 人活跃群聊：`cmd=200` 仅含 59 条记录（范围 `2025-12-28..2026-06-06`），与 `cmd=301` 重合仅 4 条；**`cmd=301` 拉出全部 111 条权威消息（107 条不在 `cmd=200` 中，范围同为 `2025-12-28..2026-06-06`）**；单聊 `0:1:...` 同样 `HTTP 200` 直拉成功 | **核心定型**：仅 **`cmd=301`** 写入可见消息时间线并维护连续覆盖区间；`cmd=200` 只做会话发现与变更唤醒信号，并叠加上层 `cmd=301` 巡检兜底（N3、N4）。 |
| **`f11`/`f12`/`f9` 撤回语义核实（M11.2）** | 检查全部 384 条 `cmd=200` + 111 条 `cmd=301` 消息的 `f11`/`f12`/`f9` | `f11` 为 13 位毫秒时间戳（如 `1775914426671`，实为 `version`），非布尔标记；`f12` 为 `0:54 / 1:57`；**真实撤回键位于 `f9`（`ext` map）**：`s:is_recalled`、`s:recall_uid`、`s:recall_role`、`a:recalled_msg_type`；另存在 `type_code=50002` 含 `s:target_server_message_id` 与 `s:invisible`（注：本次探针只打印了键名，PR #0 顺带回填 `s:is_recalled` 实际取值，代码侧兼容 `"true"`/`"1"` 及 `s:recall_uid` 辅助判断） | 避免将正常变更消息误标撤回；过滤 `s:invisible` 与内部控制消息，统一以 `messages.visible` 列区分。 |
| **群元信息与成员完整性（M11.4）** | `POST imapi.douyin.com/v2/conversation/get_info_list`（`cmd=610`） | 24 人群实测：`f7(member_count)=24`、`f6.f1(returned_participants)=24`、`f6.f2(has_more)=0`；同时返回 `f50`（群名/头像/公告/群主）与 `f51`（置顶/免打扰） | `f6.f2 == 1 || len(f6.f1) < f7` 均标 `members_partial=1`，防止截断列表覆盖完整群成员。 |
| **批量联系人 & 加密图片解密** | `POST www.douyin.com/aweme/v1/web/im/user/info/` + CDN GET + Go `crypto/aes` GCM | `im/user/info` `HTTP 200 status_code=0` 返回 `uid/nickname/avatar`；图片 `240912B` → AES-256-GCM 解密 `240884B` 有效 `image/jpeg` | 纯 Go 标准库零外部加密依赖跑通。 |
| **宿主前置缺陷（M2 实测）** | `morning channel check --transport yamux --tier t3` | `cmd/morning/channel_check.go:891-933` 缺少 `/api/channel/tasks` 路由（WS 版有）；SDK 上报任务即触发断线退出 | 列为 **PR #0 宿主前置修复项**，在 `morning` 补齐 yamux 测试桩路由与回归单测。 |

---

## 二、标杆与 `morning` 宿主契约对齐

1. **Channel 协议与 SDK**：严格对齐 `morning` 仓库的 `docs/channel/openapi.json`、`docs/channel/README.md` 与 `github.com/vibeidle/morning/pkg/channel`（含 `pkg/channel/content`、`pkg/id`、`pkg/mediaref`）。
2. **托管服务监督语义（Authoring §5.4）**：由 Admin Plugin 通过 `morning.exec.{startService,stopService,listServices}` 拉起与管理 `douyin-engine daemon`（服务名 `douyin-engine`），Morning 自动注入 `MORNING_PLUGIN_DATA_DIR`、`MORNING_CHANNEL_*` 与 `MORNING_SERVICE_SUPERVISED=1`；进程监听 `stdin` EOF 与 `SIGINT`/`SIGTERM`，在关闭预算内优雅落盘并释放 `daemon.lock` 与控制通道。
3. **双形态解耦标杆（对齐 `channel-engine-guide.md`）**：数据面走 `douyin-engine` Go 单二进制 + `pkg/channel`；控制面走 `plugins/morning/`（`visibility: "admin"`、`permissions: ["exec"]`、`engines.morning: ">=0.0.3"`），通过托管服务与短命 `douyin-engine ctl` 完成安装、更新、启停、Cookie 导入、同步、存储清理与诊断；`morning` 主仓**不存放任何第三方平台（抖音）品牌图标**，而是通过 PR #0 在 Channel 协议中向后兼容地新增可选 `icon` 字段（复用 `PluginIcon` 同款安全 `<path>` / Lucide 校验与渲染机制），由各外部 Channel 自行携带图标。

---

## 三、目标规格

### 3.1 目标、非目标与已否决方案

- **MVP 目标**：交付单一纯 Go 1.27 二进制 `douyin-engine`（零 CGO、零浏览器、支持 macOS/Linux 与 Windows）、配套 `morning` Admin Plugin（托管服务控制面 + 自安装/自更新），以及 `morning` 侧 PR #0（M2 修复 + Channel 协议可选 `icon` 通用能力）；支持拷贝 Cookie 登录单个抖音账号，通过 `morning channel check --transport yamux --tier t3` 全项验证，在 `morning` 内置 `conversation` 视图中完整浏览会话、目录、搜索结果、解密媒体与文本回复。
- **明确非目标**：不做二维码/短信登录与浏览器自动化；不做主动撤回、标记已读及非文本消息发送（附件/提及/引用/子会话）；不做 `ui://manifest` 定制前端页面（使用 `builtinView: "conversation"`）；不做 Channel 自建 S3 上传队列；不做单进程多账号并发（多账号通过独立 `accountID` 与独立数据目录实现）。
- **已否决方案**：封装 `douyin-chat-export`/Playwright；Go+CDP 驱动本机 Chrome；仅做纯 Plugin 不起独立 Channel 进程；按 `daily_stats` 预聚合支撑 `message.estimate`；重复暴露与 `payload.link` 重叠的 `share.inspect` 工具。

### 3.2 部署契约、参数优先级、进程模型与 CLI（修复 M8、M9、N5、R4、R-d）

#### 安装位置与查找顺序
- **标准二进制安装路径**：`$MORNING_HOME/bin/douyin-engine`（Windows 为 `%USERPROFILE%\.morning\bin\douyin-engine.exe`）。
- **Admin Plugin 查找顺序**：
  - macOS / Linux：① `$MORNING_HOME/bin/douyin-engine` → ② `$HOME/.morning/bin/douyin-engine` → ③ 系统 `PATH` 中的 `douyin-engine`；
  - Windows：① `%USERPROFILE%\.morning\bin\douyin-engine.exe` → ② 系统 `PATH` 中的 `douyin-engine.exe`（直接按候选路径调用，绝不在 Windows 上调用 `/bin/sh` 或用 PowerShell 包装 `ctl`/`daemon`）。
  - 均未找到时返回结构化 `not_installed` 状态，并在插件页提供一键安装按钮（调用 `scripts/install.sh` / `scripts/install.ps1`）。

#### 运行参数来源优先级（Guide §4）

| 参数 | 优先级（从高到低） | 默认值 / 说明 |
|---|---|---|
| **DataDir** | `--data-dir` > `DOUYIN_DATA_DIR` > `MORNING_PLUGIN_DATA_DIR` > `$MORNING_HOME/data/plugins/douyin` | 插件函数与托管服务自动继承 `MORNING_PLUGIN_DATA_DIR`，不传 `--data-dir`；`MORNING_HOME` 为空时依次解析 `HOME`/`USERPROFILE`/`os.UserHomeDir()` + `/.morning/data/plugins/douyin` |
| **MorningURL** | `--morning-url` > `MORNING_CHANNEL_ADDRESS` > `DOUYIN_MORNING_URL` | `unix://$MORNING_HOME/run/channel.sock`（兼容 `morning channel check` 注入 `MORNING_CHANNEL_ADDRESS`） |
| **MorningKey** | `--key` > `DOUYIN_MORNING_KEY` > `MORNING_CHANNEL_KEY` > `MORNING_API_KEY` | `unix://` 免填 |
| **ChannelType** | `--channel-type` > `MORNING_CHANNEL_TYPE` | `"douyin"` |
| **AccountID** | `--account-id` > `MORNING_CHANNEL_ACCOUNT_ID` | `"default"`（换新抖音账号必须分配新 `accountID` 与新 `DataDir`） |

#### 托管服务生命周期与系统代理契约（Guide §4, §5）
1. **托管服务控制**：Admin Plugin 通过 `morning.exec.{startService,stopService,listServices}` 以服务名 `douyin-engine` 启动/停止/重启 `douyin-engine daemon`；首次导入凭据成功后若服务未运行则自动拉起，执行引擎自更新后若服务在运行则自动重启。
2. **`stdin` EOF 防孤儿退出**：当 `MORNING_SERVICE_SUPERVISED=1` 时，`daemon` 启动独立 goroutine 监控 `os.Stdin` 至 EOF/错误并立即取消上下文，确保在宿主退出预算内关闭 SQLite、释放 `daemon.lock` 与控制通道。
3. **默认系统代理**：所有对外请求（抖音 API/IM/Creator、媒体 CDN 下载、自更新器）默认启用系统代理模式——环境变量（`HTTPS_PROXY`/`HTTP_PROXY`/`ALL_PROXY`/`NO_PROXY`）优先，未配置时自动探测 macOS `scutil --proxy` 或 Windows WinINet 注册表，强制放行 loopback（`127.0.0.1`/`::1`/`localhost`），并在 `ctl doctor` 摘要与日志中对代理凭据脱敏。

#### 数据目录权限、跨平台锁、控制 IPC 与多账号文件布局（v2）
- 启动时强制将 `<DataDir>` 及子目录收紧为 `0700`，所有数据文件、`accounts.json`、`credentials.json`、`control.sock`、`*.lock` 为 `0600`。
- 对 `<DataDir>/daemon.lock` 加进程级独占文件锁（Unix `syscall.Flock`，Windows `golang.org/x/sys/windows.LockFileEx`），并对每个账号目录加 `account.lock`，防止并发实例或离线写入竞态。
- 控制 IPC：Unix 使用 `<DataDir>/control.sock`（`0600`，启动前校验 `sun_path` 长度上限）；Windows 使用 `github.com/Microsoft/go-winio` 每用户 SDDL Named Pipe（`\\.\pipe\morning-douyin-ipc-<sha256(userSID + "\x00" + lower(clean(dataDir)))[:16]>`）。
```text
<DataDir>/                                # 0700
  daemon.lock                             # 0600，单实例独占锁（Unix Flock / Windows LockFileEx）
  control.sock                            # 0600，Unix 控制口（Windows 使用 Per-User Named Pipe）
  accounts.json                           # 0600，原子写盘 + fsync，保存账号清单与 generation
  accounts/<accountID>/                   # 0700，accountID = "dy_" + uid（^[a-zA-Z0-9][a-zA-Z0-9_-]{0,63}$）
    account.lock                          # 0600，单账号运行时独占锁
    credentials.lock                      # 0600，凭据写盘互斥锁
    credentials.json                      # 0600，含 generation、bound_uid、cookies、sid_guard 元数据
    state/                                # 0700，pkg/channel StateDir（registration & fingerprint）
    db/douyin.db                          # 0600，SQLite WAL + FTS5
    media/<fileID>.<ext>                  # 0600，解密后媒体本地缓存
```

#### CLI 子命令与多账号契约（v2）
- `douyin-engine daemon [--data-dir <dir>] [--morning-url <url>] [--key <k>] [--channel-type douyin] [--account <id>]`（常驻 `AccountSupervisor`，0 账号也保持在线提供 IPC；每个启用账号独立注册一个 `morning` Channel，默认显示名 `label` / `nickname` / `"抖音"`；`MORNING_SERVICE_SUPERVISED=1` 时监听 `stdin` EOF 在 `<2.5s` 内释放全部账号与控制口）
- `douyin-engine ctl status [--data-dir <dir>] [--json]`（离线严格只读 `store.OpenReadOnly`，零 sidecar，兼容 `0500` 目录）
- `douyin-engine ctl doctor [--data-dir <dir>] [--json]`（离线严格只读，输出 `overall` 与结构化 `checks` 列表）
- `douyin-engine ctl account add [--label "..."] [--no-verify] [--account <id>] --stdin [--data-dir <dir>] [--json]`（仅从 stdin/文件读取，先原子写 `credentials.json` 再更新 `accounts.json` 并支持失败回滚；同 UID 就地更新不重复创建；守护进程在线时实时拉起/热更新）
- `douyin-engine ctl account update --account <id> [--label "..."] [--no-verify] [--stdin] [--data-dir <dir>] [--json]`（校验 UID 与目标账号一致，不匹配返回 `account_uid_mismatch`）
- `douyin-engine ctl account start|stop|restart --account <id> [--data-dir <dir>] [--json]`
- `douyin-engine ctl account sync [--account <id>] [--session <conv_id>] [--data-dir <dir>] [--json]`
- `douyin-engine ctl account clear-auth --account <id> [--data-dir <dir>] [--json]`（仅清该账号 `credentials.json`，保留本地库与媒体缓存）
- `douyin-engine ctl account remove --account <id> [--purge] [--data-dir <dir>] [--json]`（先停该账号再移出 `accounts.json`，`--purge` 删除账号目录）
- `douyin-engine ctl storage stats [--account <id>] [--data-dir <dir>] [--json]`（离线严格只读）
- `douyin-engine ctl storage clean [--account <id>] --target media [--data-dir <dir>] [--json]`（先探库可写，再按实际删除结果选择性重置 `media_assets`）
- `douyin-engine ctl update check|apply [--manifest-url <url>] [--channel latest] [--json]`
- `douyin-engine version [--json]`

#### 双轨 GitHub Release 与 `manifests` 分支（Guide §2）
- 引擎标签 `engine/v*`（`.github/workflows/release-engine.yml`）：`GOWORK=off` 跑 `go vet`/`go test -race`，纯 Go 交叉编译 `darwin/arm64`（`.tar.gz`）与 `windows/amd64`（`.zip`），附 `checksums.txt`，更新 orphan `manifests` 分支 `engine/manifest.json`（4 次推送冲突重试，稳定版 `--latest`，预发布 `--prerelease --latest=false`）。
- 插件标签 `plugin/v*`（`.github/workflows/release-plugin.yml`）：跑 `node --test`，经 `scripts/update-manifest.py pack-plugin` 确定性打包 `plugins/morning/` 并计算 W3C SRI `sha256-...`，始终 `--latest=false` 发布 GitHub Release 并更新 `manifests:plugin/manifest.json`（`--min-morning ">=0.0.3"`），且 `--allow-overwrite` 回刷旧版本时保护 `channels.latest` 不回退。

### 3.3 认证、单写者凭据与生命周期（修复 M7、M8、N5、R3、R-a）

1. **三格式兼容导入**：支持原始 `Cookie:` 字符串、Chrome `Copy as cURL`（含 `-b`、`-H 'cookie:'`、单/双引号、`$''` 转义）、cookie-editor JSON 数组。仅保留 `.douyin.com`/`douyin.com` 作用域键，校验 `sessionid` 非空。
2. **单写者、`credentials.lock` 与磁盘 `generation` 校验（M8、R-a）**：
   - **`daemon` 在线时**：`daemon` 是唯一写者，CLI 仅通过本机控制 IPC（Unix `control.sock` / Windows Named Pipe）提交候选凭据或清除指令，由 `daemon` 串行执行验活 → `bound_uid` 校验 → 持有 `credentials.lock` → 比对磁盘 `generation` → `generation+1` 原子写盘（temp + `0600` + `fsync` + rename）→ 内存热重载。
   - **离线写入防竞态（R-a）**：CLI 仅在 `daemon.lock` **未被占用**时才允许走离线写入（持有 `credentials.lock` 后验活、校验 `bound_uid` 与磁盘 `generation` 并写盘）；若 `daemon.lock` 已被占用但控制 IPC 不通，CLI 必须直接报错（`service_unreachable`），**禁止退回离线写盘**。
   - **`Set-Cookie` 防抖回写**：吸收 `Set-Cookie`（如 `ttwid`）写回磁盘前须持有 `credentials.lock` 并比对**磁盘上当前 `generation`** 与内存快照 `generation`，不一致则立即丢弃待写内容，并通过唯一加载入口重新加载磁盘凭据。
3. **唯一入口 `bound_uid` 强校验**：放在加载/生效凭据的唯一入口；首次绑定用单条 SQLite 原子事务写入 `account_meta(id=1, bound_uid=...)`。任何 `uid != bound_uid` 的凭据均返回 `common.conflict`（明确提示“该实例已绑定其他抖音账号，换号请新建独立 `accountID` 与数据目录”）。
4. **错误分级与恢复路径（R3）**：区分 **`auth_expired`**（明确未登录/会话失效码 → 停止高频轮询，保留 30 分钟一次低频探活，本地只读可用，远端回源返 `channel.action_required` 503）与 **`degraded`**（网络超时/HTTP 429/5xx/临时限流 → `10s→5m` 指数退避，不要求重贴 Cookie）。
5. **全链路脱敏（M7）**：Plugin Cookie 导入 `ui.server` handler 必须同时声明 **`"redactInput": true`**（`plugin.json`）与 **`redactStdin: true`**（`exec.start`）；CLI stderr 与所有日志严禁出现 Cookie/`sessionid`/`skey` 明文。

### 3.4 同步引擎、连续覆盖模型与实时事件隔离（修复 M1、M5、M10、M11、N1–N4、R-b、R-c、R-e）

#### 双源职责边界与连续覆盖不变量（N3、N4）
1. **唯一时间线写者不变量（N3）**：**只有 `cmd=301`（`get_by_conversation`）允许写入 `messages` 表**。`cmd=200`（`inbox=0, 2`）**绝不**直接往 `messages` 写零散聊天消息——`cmd=200` 仅用于：
   - 发现新会话（写入/更新 `conversations` 的 `conv_id`、`short_id`、`conv_type`）；
   - 将命中新记录或撤回信号（`type_code=50002` + `s:target_server_message_id`）的会话在同一 SQLite 事务内与 `sync_cursors` 一起标记 `conversations.head_dirty = 1`；
   - 如需留存无法解析的原始信号，仅写入独立 `inbox_signals` 表，不污染可见时间线。
2. **连续覆盖区间（N3）**：每个会话在 `conversations` 中维护经 `cmd=301` 权威拉取的连续覆盖区间 `[oldest_covered_cursor, head_covered_server_id]` 及对应毫秒边界 `[oldest_covered_time_ms, head_covered_time_ms]`。
   - **初始化 Bootstrap**：先扫 `cmd=200`（`inbox=0, 2`）至 `has_more=0` 发现会话并置 `head_dirty = 1` → 批量 `cmd=610` 补会话元信息 & `im/user/info` 补联系人 → 对所有 `head_dirty = 1` 会话调用 `cmd=301` 拉取首页（50 条）建立连续头部窗口，写库后同事务清除 `head_dirty = 0`（更早历史留待按需回溯或 `sync.conversation` 翻页补齐）。
   - **启动恢复与头部追齐**：进程启动时优先追齐遗留的 `head_dirty = 1` 会话。头部追齐从最新向旧翻页 `cmd=301`，停止条件为遇到任意消息的排序位置 `(timestamp_ms, server_id)` **小于等于** 旧窗口的 `(head_covered_time_ms, head_covered_server_id)`（或 `hasMore == 0`），不强求恰好命中某条可能已被删的 `server_id`；只有确认与旧窗口无缝相接后，才在**同一事务**内更新头部边界并清 `head_dirty = 0`。
   - **已有消息的变更（C1）**：追齐和巡检取回的每一页都要**整页**按 `server_id` 合并，包括位置小于等于旧头部的消息；`version_ms` 更新或 `is_recalled` 变化时更新该行。停止条件只决定是否继续翻下一页，不决定本页哪些消息入库。
   - **定点撤回（C1）**：撤回信号带 `s:target_server_message_id` 时，在置 `conversations.head_dirty = 1` 之外把目标 ID 记入 `inbox_signals`（`target_server_id`、`processed = 0`）。若目标消息已在本地但不在已取回的页中，用该消息的 `created_at_us` 作为锚点调一次 `cmd=301` 刷新；成功后才清除待处理标记（`processed = 1`）。目标不在本地时无需处理，以后回溯会取到最新状态。*（边界说明：若无 `cmd=200` 信号且被撤回目标在首页 50 条之外，允许等到下次读取或回溯时更新。）*
   - **撤回与可见性（R-b、N3）**：解析 `f9` `ext` map：`is_recalled = (ext["s:is_recalled"] == "true" || ext["s:is_recalled"] == "1" || (ext["s:is_recalled"] != "" && ext["s:recall_uid"] != ""))`；`ext["s:invisible"] == "true" || ext["s:invisible"] == "1"` 或纯内部控制消息（`type_code=50001/50002`）标为 `visible = 0`；所有列表/搜索/估算/会话预览统一过滤 `visible = 1`。遇到未知消息格式以 `msg_type="other"` + `raw_json` 落库，不跳过推进游标。
3. **双通道增量发现与主动巡检兜底（N4）**：
   - **快速路径**：每 `5s`（可配，下限 `2s`）轮询 `cmd=200`（`inbox=0, 2`），命中会话置 `head_dirty = 1` 并立即用 `cmd=301` 追齐头部；当游标前移但未产出 `dirty` 信号时，立即对最近活跃的前 10 个会话执行有界快速 `cmd=301` 追齐；
   - **兜底巡检路径（不依赖 `cmd=200`）**：按统一限速（单请求间隔 ≥200ms）轮询 `cmd=301` 首页并与本地头部比对（同时整页合并变更）——**近 7 天有活跃的会话（含群聊）每 `60s` 巡检一轮，其余历史会话每 `24 小时` 巡检一轮**；
   - **明确延迟与发现边界**：有 `cmd=200` 信号或游标前移时端到端延迟约 `5s`；无 `cmd=200` 信号时近期活跃会话延迟约 `60s`，其余历史会话最长 `24 小时`。*（已知边界：从未出现在 `cmd=200` 中的冷会话目前无法自动发现。）*

#### 历史补拉与实时事件严格隔离（M10、R-e）
1. **Bootstrap、`cmd=301` 向旧回溯、以及长时离线恢复后的首轮追齐（阈值：距离上次成功同步中断超过 `10 分钟`）**：**只写 SQLite 与更新目录，绝不发 `message.created`**。
2. **在线水位线判定**：中断不超过 `10 分钟` 时，水位线取**中断前的头部位置**，中断期间的新消息照常上报 `message.created`；中断超过 `10 分钟` 时，水位线取**本次追齐完成后的头部位置**。仅晚于水位线的 `visible = 1` 新消息发 `message.created`；已有可见消息 `is_recalled` 由 `0 → 1` 时发送 `message.updated`（合批上报，≤30 批/秒）。
3. **首次登录顺序硬约束**：拿到有效 `selfID` 后，**必须先上报带 `selfID` 的 `channel.updated`**，再发任何消息或目录事件。

#### 目录版本号、`sync.delta` 退避恢复与大群保护（M1、N2、R-c）
1. `directory_meta.directory_seq` **初始值为 `1`**（空目录也可通过 `sync.pull` 返回合法的 `seq=1` 空快照，满足 `seq >= 1` 契约）；任何导致联系人/群/群成员可见字段变化的写入必须在**同一 SQLite 事务**内递增 `directory_seq`。
2. **`sync.pull`**：在单个只读事务快照中输出 `directory_seq` 及全部 `contacts`/`groups`，确保 header/trailer `seq` 一致且幂等。
3. **超大群成员单一规则（R-c）**：当 `cmd=610` 满足 `f6.f2 (has_more) == 1 || len(f6.f1) < f7` 时标记 `members_partial = 1`：
   - 从未拿到完整成员的群：上报已知成员并在 `Group.Payload` 的 `payload.douyin.membersPartial = true` 注明；
   - 已有完整成员快照的群：保留旧完整集合，不用残缺结果覆盖。
4. **`sync.delta` 与 Conflict 退避恢复（N2）**：
   - 正常变更发送 `seq = N` 的 delta；
   - 普通 delta 遇 `conflict`：切换为发送一次 `{seq: N, fullSyncRequired: true}`；
   - **`fullSyncRequired` 自身遇 `conflict`**（真实宿主在 30s 全量同步冷却或工具未就绪期间持续返 `conflict`）：**严禁立即循环重发**，改为维护**最多 1 个待确认通知（单飞去重）**，按退避计划重试 **`500ms → 5s → 30s → 60s`**（既在 500ms 内满足 `morning channel check` 观测窗，又绝不挤占 30 批/秒事件配额）；每次连接就绪后先发一次 `{seq: currentSeq, fullSyncRequired: true}`。

#### `message.list` 连续覆盖边界与回溯语义（M5、N1）
1. **`has_more_before` 精确定义（N1）**：
   `has_more_before = (本地连续覆盖区内存在更早的匹配消息) || (history_exhausted == 0 && (未指定 start || oldest_covered_time_ms > start_ms))`
   - 当 `oldest_covered_time_ms <= start_ms` 且窗口内无匹配消息时，**直接返回合法空页 `items: []`、`has_more_before: false`**（彻底避免宿主备份近期追赶因空窗口回溯超时中断整轮备份）。
2. **触发 `cmd=301` 向旧回溯的条件**：仅当 `history_exhausted == 0` 且 `(未指定 start || oldest_covered_time_ms > start_ms)` 且满足以下任一时触发：
   - ① 显式 `before` 游标触及连续覆盖下界 `oldest_covered_cursor`；
   - ② `before="END"` **且本地连续覆盖窗口内不足以满足 `limit`**；
   - ③ 显式 `start` 早于 `oldest_covered_time_ms` 且尚未覆盖到 `start`；
   - ④ 本地尚未建立连续覆盖窗口（`head_covered_time_ms == 0`）。
3. **带过滤条件防非法空页**：回溯仍无匹配且仍满足 `has_more_before` 扩张条件时，在单请求时间预算（`8s`）内继续向旧翻页；预算耗尽仍未命中且未到 `start`/尽头时，返回可重试的 `common.unavailable`，**严禁返回 `items: []` + `has_more_before: true`**。
4. **`auth_expired` 降级分页**：本地连续覆盖区内的页正常返回并保留 `before_cursor`（满足 N1 条件时）；仅在请求真正越过本地覆盖下界需要回源 `cmd=301` 时返回 `channel.action_required`（HTTP 503）。

### 3.5 SQLite 数据模型（`PRAGMA user_version = 1`）

纯 Go `modernc.org/sqlite`，WAL 模式，外键开启。版本控制与初始化规则：
- **单一干净 v1 Schema**：全新数据库在单个 `BEGIN IMMEDIATE` 事务内原子创建全部热/冷拆分表、部分索引、FTS5 全文与二字倒排索引及 `store_stats` 触发器并写入 `PRAGMA user_version = 1`；重复打开幂等校验 `IF NOT EXISTS`。`store.OpenReadOnly` 在 `0500` 只读目录下零 sidecar，且同样预编译全部热路径只读语句并在 O(1) 读取 `store_stats`。
- **未来版本防降级写坏（fail-closed）**：写入入口 `store.Open` / `OpenContext` 与只读入口 `store.OpenReadOnly` 在任何 `chmod` 或 `sql.Open` 之前先只读解析磁盘 100 字节 SQLite 文件头与未 checkpoint `-wal` 中的有效 `PRAGMA user_version`；若 `user_version > 1`，立即返回 `ErrSchemaTooNew`，绝不修改文件权限、绝不恢复 WAL、绝不创建 `-shm` 或触碰任何行。

```sql
-- 1. 账号绑定与元信息（单行，auth reset --force 保留 bound_uid）
account_meta (
  id INTEGER PRIMARY KEY CHECK (id = 1),
  bound_uid TEXT NOT NULL,
  sec_uid TEXT NOT NULL DEFAULT '',
  unique_id TEXT NOT NULL DEFAULT '',
  nickname TEXT NOT NULL DEFAULT '',
  avatar_file_id TEXT NOT NULL DEFAULT '',
  updated_at INTEGER NOT NULL
);

-- 2. 目录全局版本（N2：初始值为 1，空目录即合法；与 users/conversations 变更同事务递增）
directory_meta (
  id INTEGER PRIMARY KEY CHECK (id = 1),
  directory_seq INTEGER NOT NULL DEFAULT 1,
  updated_at INTEGER NOT NULL DEFAULT 0
);

-- 3. 收件箱增量游标（inbox=0, inbox=2；与 head_dirty 标记同事务提交）
sync_cursors (
  inbox INTEGER PRIMARY KEY,
  cursor INTEGER NOT NULL DEFAULT 1,
  initialized INTEGER NOT NULL DEFAULT 0,
  updated_at INTEGER NOT NULL DEFAULT 0
);

-- 4. 会话表（连续覆盖区间 + head_dirty + peer_uid + members_partial）
conversations (
  conv_id TEXT PRIMARY KEY,
  short_id INTEGER NOT NULL,
  conv_type INTEGER NOT NULL,               -- 1=dm, 2=group, 3=other
  peer_uid TEXT NOT NULL DEFAULT '',        -- 单聊对方 uid（支撑 session.list filter.contactID）
  name TEXT NOT NULL DEFAULT '',
  avatar_file_id TEXT NOT NULL DEFAULT '',
  owner_uid TEXT NOT NULL DEFAULT '',
  participant_uids TEXT NOT NULL DEFAULT '[]',
  member_count INTEGER NOT NULL DEFAULT 0,
  members_partial INTEGER NOT NULL DEFAULT 0, -- 1 表示 f6.f2=1 或 len(f6.f1)<f7
  unread_count INTEGER NOT NULL DEFAULT 0,
  last_message_id TEXT NOT NULL DEFAULT '',
  last_message_time INTEGER NOT NULL DEFAULT 0,
  last_message_preview TEXT NOT NULL DEFAULT '',
  head_dirty INTEGER NOT NULL DEFAULT 1,    -- N3：待 cmd=301 头部追齐（与 sync_cursors 同事务置 1）
  head_covered_server_id TEXT NOT NULL DEFAULT '',
  head_covered_time_ms INTEGER NOT NULL DEFAULT 0,
  oldest_covered_cursor INTEGER NOT NULL DEFAULT 0,
  oldest_covered_time_ms INTEGER NOT NULL DEFAULT 0,
  history_exhausted INTEGER NOT NULL DEFAULT 0,
  last_swept_at INTEGER NOT NULL DEFAULT 0, -- N4：cmd=301 兜底巡检时间戳
  meta_synced_at INTEGER NOT NULL DEFAULT 0,
  updated_at INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX idx_conversations_order ON conversations(last_message_time DESC, conv_id ASC);
CREATE INDEX idx_conversations_peer ON conversations(peer_uid);
CREATE INDEX idx_conversations_dirty ON conversations(head_dirty, last_message_time DESC);

-- 5. 用户表（强制持久化 sec_uid；session.list 通过 LEFT JOIN users 消除 N+1 查询）
users (
  uid TEXT PRIMARY KEY,
  sec_uid TEXT NOT NULL DEFAULT '',
  unique_id TEXT NOT NULL DEFAULT '',
  nickname TEXT NOT NULL DEFAULT '',
  avatar_file_id TEXT NOT NULL DEFAULT '',
  updated_at INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX idx_users_sec_uid ON users(sec_uid);

-- 6. 权威消息热表（整数主键 id + UNIQUE server_id；冷字段 raw_json 拆至 message_raw）
messages (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  server_id TEXT NOT NULL UNIQUE,
  conv_id TEXT NOT NULL,
  sender_uid TEXT NOT NULL DEFAULT '',
  sender_sec_uid TEXT NOT NULL DEFAULT '',
  created_at_us INTEGER NOT NULL DEFAULT 0,
  timestamp_ms INTEGER NOT NULL DEFAULT 0,
  version_ms INTEGER NOT NULL DEFAULT 0,        -- 原 protobuf f11
  msg_type TEXT NOT NULL,                       -- morning 14 标准 MessageType
  awe_type INTEGER NOT NULL DEFAULT 0,
  visible INTEGER NOT NULL DEFAULT 1,           -- N3：0=s:invisible 或 50001/50002 命令消息
  content TEXT NOT NULL DEFAULT '',
  text_bytes INTEGER NOT NULL DEFAULT 0,        -- M3：UTF-8 字节数
  is_recalled INTEGER NOT NULL DEFAULT 0,       -- 源自 f9 ext["s:is_recalled"]
  reply_to_id TEXT NOT NULL DEFAULT '',
  media_json TEXT NOT NULL DEFAULT '[]',        -- model.Media[]（含图片 width/height、durationMs、media://file_<26B-base32>.<ext>）
  submessages_json TEXT NOT NULL DEFAULT '',
  payload_json TEXT NOT NULL DEFAULT ''         -- pkg/channel/content + payload.douyin
);
CREATE INDEX idx_messages_conv_visible_time ON messages(conv_id, visible, timestamp_ms DESC, server_id DESC);
CREATE INDEX idx_messages_visible_ts ON messages(timestamp_ms DESC, server_id DESC) WHERE visible = 1;
CREATE INDEX idx_messages_sender_sec_uid ON messages(sender_uid, timestamp_ms DESC) WHERE sender_sec_uid != '';

-- 7. 冷载荷侧表（list/page/search 永不读取，仅 GetMessageAny / GetMessageRaw 按需读取；随 messages 级联删除）
message_raw (
  msg_id INTEGER PRIMARY KEY REFERENCES messages(id) ON DELETE CASCADE,
  raw_json TEXT NOT NULL DEFAULT ''
);

-- 8. >=3 字全文倒排索引（contentless_delete=1，rowid = messages.id，O(log N) 更新/删除，仅索引 visible=1）
messages_fts USING fts5(content, content='', contentless_delete=1, tokenize='trigram');

-- 9. 2 字倒排索引（contentless_delete=1, detail=none, tokenize='ascii'；存去重小写 2-rune 十六进制 token，支持 >400 命中自适应切换时间序扫描）
messages_bigrams_fts USING fts5(grams, content='', contentless_delete=1, detail=none, tokenize='ascii');

-- 10. 事务触发器维护的 O(1) 统计计数表（Stats() 单行直读；同时由 AFTER DELETE 触发器清理 FTS/bigram 倒排索引）
store_stats (
  id INTEGER PRIMARY KEY CHECK (id = 1),
  conversations INTEGER NOT NULL DEFAULT 0,
  visible_messages INTEGER NOT NULL DEFAULT 0,
  total_messages INTEGER NOT NULL DEFAULT 0,
  users INTEGER NOT NULL DEFAULT 0,
  media_assets INTEGER NOT NULL DEFAULT 0,
  cached_media_bytes INTEGER NOT NULL DEFAULT 0,
  cached_media_files INTEGER NOT NULL DEFAULT 0
);

-- 11. 收件箱原始信号与待处理定点撤回表（N3、C1：隔离 cmd=200 信号，不混入 messages）
inbox_signals (
  server_id TEXT PRIMARY KEY,
  inbox INTEGER NOT NULL,
  conv_id TEXT NOT NULL DEFAULT '',
  type_code INTEGER NOT NULL DEFAULT 0,
  target_server_id TEXT NOT NULL DEFAULT '', -- C1：s:target_server_message_id
  processed INTEGER NOT NULL DEFAULT 0,      -- C1：0=待定点刷新, 1=已处理
  raw_json TEXT NOT NULL DEFAULT '',
  received_at INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX idx_inbox_signals_pending ON inbox_signals(processed, conv_id);

-- 12. 媒体资产表（M6：file_id 必须由 morning pkg/id.NewTypeID("file") 生成）
media_assets (
  file_id TEXT PRIMARY KEY,              -- 例："file_01j..."（26 位 Crockford base32 TypeID）
  source_key TEXT NOT NULL UNIQUE,
  msg_server_id TEXT NOT NULL DEFAULT '',
  conv_id TEXT NOT NULL DEFAULT '',
  kind TEXT NOT NULL,                    -- image | video | poster | voice | sticker | avatar | cover
  origin_url TEXT NOT NULL DEFAULT '',
  tos_key TEXT NOT NULL DEFAULT '',
  skey TEXT NOT NULL DEFAULT '',
  mime_type TEXT NOT NULL DEFAULT '',
  ext TEXT NOT NULL DEFAULT '',
  size_bytes INTEGER NOT NULL DEFAULT 0,
  sha256 TEXT NOT NULL DEFAULT '',
  local_path TEXT NOT NULL DEFAULT '',
  status TEXT NOT NULL DEFAULT 'pending',-- pending | cached | failed | expired
  last_accessed_at INTEGER NOT NULL DEFAULT 0,
  created_at INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX idx_media_assets_cached_kind_size ON media_assets(kind, size_bytes) WHERE status = 'cached';
```

### 3.6 消息、Payload、Media 与文件引用契约（M6）

全部标准 Payload 字段使用 `github.com/vibeidle/morning/pkg/channel/content` 构造，抖音专属字段统一放进 `payload.douyin`：

| 抖音消息形态 | `Message.Type` | 标准字段（与 `morning` 前端渲染器精确对齐） |
|---|---|---|
| 普通文本 (`0/700/701/703`) | `text` | 原文；引用消息填 `ReplyTo` + `content.Payload{Quote: ...}` |
| 加密图片 (`2702-2704`) | `image`（解密嗅探为 MP4 自动修正为 `video`） | `Media: [{Type:"image", URL:"media://<fileTypeID>.jpg"}]` |
| IM 视频 (`video.vid` + `poster`) | `video` | `Media: [{Type:"video", URL:"media://<vidID>.mp4", Thumbnail:"media://<posterID>.jpg", DurationMs:...}]` |
| 语音 (`resource_url` + `duration`) | `voice` | `Media: [{Type:"voice", URL:"media://<fileID>.mpeg", DurationMs: int64(ms)}]` |
| 表情/贴纸 (`500..520`) | `sticker` | `Content: "[<display_name>]"` + `Media: [{Type:"sticker", URL:"media://<fileID>.<ext>"}]` |
| 分享视频/直播/商品/评论/POI (`11054..11070`, `10500`, `10401`, `800-805`, `9000`) | `link` | `content.Payload{Link: &content.Link{URL, Title, Description, Source:"抖音", Thumbnail:"media://..."}}` + `payload.douyin: {kind, itemId, author, ...}` |
| 用户名片 | `contact` | `content.Payload{Contact: &content.Contact{ContactID, Name, Avatar:"media://..."}}` + `payload.douyin: {secUid, profileUrl}` |
| 合并转发 (`13600`) | `forward` | `content.Payload{Forward: &content.Forward{Title: "..."}}` + 内联 `Submessages`（≤5 层、≤1000 条） |
| 撤回 / 系统提示 | `recall` / `system` | 渲染模板后的纯文本提示 |
| 未知类型 | `other` | 安全摘要 + 保留 `raw_json` |

- **文件 ID**：必须由 `id.NewTypeID("file")` 生成 26 位 Crockford base32 TypeID。
- **`file.resolve`**：已知文件返回空 `url`（由宿主回落到 `/files/*` 代理）；单项错误仅限 `not_found`、`pending`、`invalid`；`channel.action_required`（503）仅在 `GET /files/*` 真正需回源但凭据失效时返回。

### 3.7 媒体解密、流式服务与安全策略（R1、R2）

1. **回源与请求解耦（R1）**：`singleflight` 后台下载与解密使用服务级 context（图片 30s、视频 5m），单个客户端超时不中断后台任务；单请求等待达 `45s` 未就绪返 `503`（可重试）；**`HEAD /files/*` 绝不触发远端下载**。
2. **逐跳防 SSRF 校验（R1）**：初始请求及每一次重定向均校验：① 仅 HTTPS；② 域名属抖音/字节 CDN 白名单；③ 目标 IP 为公网地址；④ 响应体限额（图片 ≤50 MiB、合并转发 ≤16 MiB、视频 ≤512 MiB）。
3. **解密管线**：图片/封面 AES-256-GCM + magic bytes 嗅探；IM 视频（PR #3）`batch_play_info` + 纯 Go MPEG-CENC AES-128-CTR + 纯 Go `moov` 前移（如 `mp4ff`）；语音/表情/头像直下原子落盘（表情按 SHA-256 去重）。
4. **缓存保留与 403 刷新（R2）**：聊天图片/语音/视频默认**不自动 LRU 淘汰**（仅头像与封面默认 `512 MiB` LRU；提供可选 `DOUYIN_MEDIA_CACHE_MAX_BYTES` 并在插件页提示超限后果）；遇 CDN `403`/`410` 先尝试 `cmd=301` 刷新消息 URL 一次，再失败才标 `expired`。

### 3.8 Tool 契约、Skill 资源与配套 Admin Plugin（M1、M3、M4、M7、R5）

#### 标准工具（Tier `t3`）
- **PR #1（`t2`）**：`channel.info`、`session.list`（显式声明 `filter: {contactID, groupID}`）、`session.get`、`message.list`（完整实现 N1/N3/M5 连续覆盖边界与回溯）、`message.get`、`message.search`（M4：`trigram` + `<3` 字转义 `LIKE`/`instr`，仅查 `visible=1`）、`file.resolve` + `GET/HEAD /files/*`。
- **PR #2（`t3`）**：`sync.pull`（单事务快照，`seq >= 1`）、`contact.get`、`group.get`、`message.estimate`（M3：按 `messages(conv_id, visible=1, timestamp_ms, text_bytes, msg_type)` 实时聚合 `hour`/本地时区 `day`，范围早于 `oldest_covered_time_ms` 且 `history_exhausted=0` 返回 `unavailable`）、`message.send`（纯 HTTP `cmd=100` 文本发送，见下方修订记录）。

#### 抖音扩展工具（精简去重）
- `account.health`（`readOnly: true`）：返回 `authState`、`boundUid`、`cookieExpiresAt`、`remainingDays`、`dataDir`、`lastSyncAt`、`inboxCursors`、`dbStats`、`mediaCacheBytes`、`lastError`。
- `sync.now`（`readOnly: false`）：立即触发一轮 `cmd=200` + `head_dirty` 会话 `cmd=301` 同步。
- `sync.conversation`（`readOnly: false`）：按指定 `sessionID` 触发 `cmd=301` 向旧回溯（`maxPages` 默认 5、上限 50）或刷新会话元信息。
- `notice.list` / `history.list` / `watchlater.list` / `creator.works` / `creator.overview`（均 `readOnly: true`）：读取账号通知与未读数、观看历史、稍后再看、创作者作品列表与数据概览。
- `forward.resolve`（`readOnly: true`，PR #3）：按需拉取并解密 `aweType=13600` 合并转发远端正文。

#### 资源与 UI
- `ui://manifest`：`{"builtinView": "conversation"}`。
- `skill://douyin/SKILL.md`：告知 Agent 文本发送边界（仅在用户明确要求时调用 `message.send`）、通讯录同步、搜索/回溯与 5 个只读工具用法，以及遇到 `channel.action_required` 时引导管理员前往 `/plugins/douyin/main` 更新 Cookie。
- **配套 Admin Plugin（`plugins/morning/`）**：`plugin.json` 设 `name: "douyin"`、`visibility: "admin"`、`permissions: ["exec"]`；页面 `/plugins/douyin/main` 展示安装状态、登录态与剩余天数、数据目录一致性诊断、Cookie 粘贴框（`redactInput: true` + `redactStdin: true`）、清除凭据、手动同步；`ui.actions` 在 `channel.header` 挂「抖音账号设置」跳转 `/plugins/douyin/main`（`channelTypes: ["douyin"]`）。

---

## 四、风险档位、测试接缝与显式规范 Checklist

- **Door**：`one-way`；**审查档位**：标准档（含安全与协议一致性专项）。
- **测试接缝**：
  1. `DouyinTransport`（`httptest.Server` 回放真实 Protobuf 线格式：双 inbox `cmd=200`、`cmd=610` 含 `f6.f2=0/1` 及 `len<f7`、`cmd=301`、撤回 `f9` `ext` & `50002`、`s:invisible`、合成 AES-256-GCM/CENC 密文、403 刷新、鉴权失效与临时限流分支）；
  2. `morning channel check --transport yamux --tier t3` 黑盒套件 + 独立「连续返回 conflict 30 秒」宿主桩单测；
  3. Admin Plugin 单测（校验 `redactInput: true` + `redactStdin: true`，断言合成 Cookie 在回执与日志中出现次数为 0）。

### 显式规范 Checklist（编码与审查共尺）
- [ ] **Go & 依赖**：Go 1.27，纯 Go 零 CGO，依赖兼容 AGPLv3/MIT 且首次真实使用引入。
- [ ] **宿主 M2 前置**：`morning` yamux `channel check` 已补齐 `/api/channel/tasks` 路由与回归测试。
- [ ] **安全与脱敏**：`<DataDir>` `0700`、数据/凭据/socket `0600`、`daemon.lock` 跨平台单实例锁；Plugin Cookie handler 双设 `redactInput: true` + `redactStdin: true`；CLI stderr 与所有日志零凭据泄露；媒体下载逐跳校验 HTTPS + 白名单 + 公网 IP + 体积上限。
- [ ] **单写者与防跨号**：`daemon` 在线唯一写 `credentials.json`，所有写盘持 `credentials.lock` 并比对磁盘 `generation`；`daemon.lock` 占用且控制 IPC 不通时 CLI 报错；`bound_uid` 唯一入口强校验，`ctl auth reset --force` 保留 `bound_uid`。
- [ ] **时间线连续性与巡检兜底**：仅 `cmd=301` 写 `messages`；`head_dirty` 与 `sync_cursors` 同事务提交；`messages.visible` 统一过滤；双通道同步（`cmd=200` + `cmd=301` 巡检）；历史/回溯/中断超 10 分钟补拉不发 `message.created`；首次登录先发带 `selfID` 的 `channel.updated`。
- [ ] **协议精确对齐**：`directory_seq` 初始为 `1`；`sync.delta` conflict 单飞退避重试（`500ms→5s→30s→60s`）；`session.list` 声明 `{contactID, groupID}` filter；`message.list` 完整实现 N1 `start` 下界与连续覆盖回溯规则；`message.search` `trigram` + `<3` 字转义 `LIKE`；`message.estimate` 实时聚合 `hour`/本地 `day`；`content.Payload` + `payload.douyin` + `durationMs` + `id.NewTypeID("file")` + `file.resolve` 空 `url`。
- [ ] **测试纪律**：100% 合成 fixture，无 `t.Skip`，无 `<1s` 紧壁钟断言，无真实网络/真实 `$HOME` 依赖。

---

## 五、分批实施计划

- **PR #0（前置解锁 — `morning` 主仓独立 worktree）**：
  - 修复 M2（`cmd/morning/channel_check.go` yamux harness 补 `/api/channel/tasks` 路由 + 回归单测）；
  - Channel 协议向后兼容扩展可选 `icon` 字段（与 `PluginIcon` 同构的安全结构：`name` 或严格校验的纯单 `<path d="...">` + `viewBox` + `mode: "fill"|"stroke"`），持久化到 `channels` 表（按 `AGENTS.md` 递增 `schema.CurrentVersion` 并追加迁移），前端 `ChannelIcon` 优先渲染 Channel 自带 `icon`，无则回退内置 `BRAND_MARK_GEOMETRY` 与 `<Cable />`；重新生成 OpenAPI 与 Web API 类型并记录 `CHANGELOG.md`。`morning` 主仓不存放抖音图标。
  - 并行可补验 `s:is_recalled` 实际取值、真实新消息对 `cmd=200` 的触发、以及 `batch_play_info` / `merge_msg_card` / `audio/recognition` 纯 HTTP 可用性（不阻塞 PR #1 编码）。
- **PR #1（曳光弹 — 核心闭环，达到 `t2`）**：
  - 工程骨架、单写者凭据与热更新、SQLite Schema + FTS5/LIKE 搜索、`cmd=200` 唤醒 + `cmd=301` 权威时间线 + `cmd=301` 巡检兜底 + `cmd=610` + `im/user/info`、图片 AES-256-GCM 按需解密与 `/files/*`（`singleflight` + 逐跳防 SSRF + `HEAD` 不下载）、`t2` 全部标准工具 + `morning channel check --tier t2` 通过。
- **PR #2（目录 `t3` + 配套 Admin Plugin 闭环）**：
  - `directory_seq`、`sync.pull`、`contact.get`、`group.get`、`sync.delta` 单飞退避恢复、`message.estimate`、`account.health`/`sync.now`/`sync.conversation`、`skill://douyin/SKILL.md`、`morning channel check --tier t3` 全通；
  - 实现 `plugins/morning/` Admin 控制面（`redactInput`+`redactStdin`、数据目录一致性诊断、安装指引），完成端到端真实体验与截图验收。
- **PR #3（次级媒体能力扩展）**：
  - 补齐 IM 视频 MPEG-CENC 解密 + `moov` 前移、合并转发 `forward.resolve`（`Submessages` 展开）与（若探通）`voice.transcribe`。

---

## 六、核心行为验收条件

1. **凭据导入、热生效与零泄露（M7、M8、M9、R-a）**
   - 前置：`douyin-engine daemon` 已通过托管服务运行或处于未启动态；Admin Plugin 继承 `MORNING_PLUGIN_DATA_DIR`。
   - 操作：在 `/plugins/douyin/main` 提交合成 Chrome Copy-as-cURL；检查脚本回执、插件日志、stderr 与 `credentials.json`。
   - 必须发生：经 `redactInput: true` + `redactStdin: true` 转交给 `douyin-engine ctl auth import --json` 验活后持 `credentials.lock` 校验磁盘 `generation` 原子写入 `0600` 文件，返回脱敏账号信息与 `sid_guard` 剩余天数，若托管服务未运行则自动拉起 `douyin-engine` 服务并触发初始化同步；合成 Cookie 字符串在回执与日志中出现次数为 `0`；`daemon.lock` 占用且控制 IPC 不通时 CLI 直接报错。
   - 不得发生：明文 Cookie 落日志/回执；旧 `Set-Cookie` 回写覆盖新凭据；服务未运行或目录不一致时误报就绪。
2. **跨账号隔离与同账号重建（M8、N5）**
   - 前置：目录 `<D>`（绑定 `douyin/default`）已绑定账号 A 并存有消息。
   - 操作：尝试向 `<D>` 导入账号 B 的有效 Cookie；另停服执行 `auth reset --force` 后再分别尝试导入账号 B 与账号 A。
   - 必须发生：两次导入账号 B 均在唯一加载入口返回 `common.conflict` 拒绝（提示换号须新建独立 `accountID` 与目录）；停服执行 `auth reset --force` 后清空本地库/缓存但保留 `bound_uid=A`，重新导入账号 A 可重建完整本地库。
3. **双源连续时间线、巡检兜底、事件隔离与 `t3` 一致性（M1、M4、M10、N2、N3、N4）**
   - 前置：模拟上游存在 ≥2 会话（含单聊 `0:1:...` 与 24 人群聊，群聊中有大量仅在 `cmd=301` 的历史消息、撤回消息、`s:invisible` 消息与中文“吃火锅”文本）。
   - 操作：① 完成初始化并从最新一路翻页到最早；② 模拟在 `sync_cursors` 提交后、`cmd=301` 执行前强杀进程再重启；③ 在模拟上游分别通过「`cmd=200` 有记录」和「仅 `cmd=301` 新增、`cmd=200` 无记录」两种方式追加新消息；另测试「只产生撤回、不产生新消息」，撤回目标分别位于首页内与第 2 页之后；④ 运行 `morning channel check --transport yamux --tier t3`、测试 `message.search("火锅")` / `"吃火锅"` / `"a%b"`、`session.list(filter={contactID})`，并跑「连续返回 conflict 30 秒」宿主桩测试。
   - 必须发生：初始化仅拉首页 50 条，一路翻页回溯后得到的可见消息 ID 集合严格等于上游 `cmd=301` 全部可见消息（无中间缺口）；游标提交后强杀重启由 `head_dirty=1` 自动补齐不漏消息；初始化历史消息不发 `message.created`；首次登录先发带 `selfID` 的 `channel.updated`；两种新消息路径（信号路径与巡检路径）均入库并上报 `message.created`；纯撤回场景下首页内与第 2 页之后的目标消息均更新本地并各上报一次 `message.updated`；`s:invisible` 消息不出现；1/2/3 字中文与特殊字符字面命中；conflict 30 秒桩测试下重试次数严格受退避上限约束且不阻塞 `message.created`；`check --tier t3` 100% 通过。
4. **`message.list` 连续覆盖边界、空窗口与过滤分页（M5、N1）**
   - 前置：会话本地连续覆盖最新 20 条（覆盖下界为 3 天前），`history_exhausted=0`，远端仍有更早历史（含跨 3 页才命中的 `senderID` 过滤消息）。
   - 操作：分别测试 ① `start=昨天, before="END"`（窗口内无消息）；② 翻到第 20 条检查 `has_more_before`；③ 携带 `before_cursor` 越界回溯；④ 带过滤条件跨多页查询；⑤ `auth_expired` 下读取本地页与越界页。
   - 必须发生：① 直接返回合法空页 `items: []`、`has_more_before: false`，不触发无限回溯；② 未到远端尽头且未设 `start` 时返回 `has_more_before=true` 与有效 `before_cursor`；③ 越界自动拉 `cmd=301`；④ 过滤且预算耗尽返回可重试 `unavailable` 而非非法空页；⑤ `auth_expired` 下本地页正常返回、越界请求返回 `channel.action_required`（503）。
5. **媒体按需解密、并发解耦与安全边界（M6、R1、R2）**
   - 前置：库中存在未缓存的加密图片（`media://file_<26B-base32>.jpg`）。
   - 操作：发起 `HEAD /files/...`、并发 5 个 `GET /files/...`（含 `Range: bytes=0-1023` 且中途取消第 1 个请求）、以及指向内网/非白名单的 302 重定向样例。
   - 必须发生：`HEAD` 不触发回源；5 个并发 `GET` 经 `singleflight` 仅触发 1 次上游下载且不因首个请求取消而中断，解密落盘后返回 `206 Partial Content`；非白名单/内网重定向在逐跳校验阶段被拒；`file.resolve` 对已知文件返回空 `url` 且不暴露原始 CDN URL 或 `skey`。


---

## 七、后续修订记录（Route 2 与 `message.send` 扩展）

在 v3-frozen 基线基础上，经纯 HTTP 实测验证后新增以下扩展能力与边界约束：

1. **纯 HTTP 文本发送（`message.send` / `cmd=100`）**：
   - 通过 `POST {IMAPIBaseURL}/v1/message/send`（`cmd=100`，`aweType=700`）向已有单聊/群聊顺序发送 1–100 个纯文本块；不支持非文本类型、附件、提及、引用、子会话或非空 `options`（统一显式返回 `common.invalid_argument`，绝不静默丢弃）。
   - 临时发送回执以 `version_ms=0` 通过 `INSERT OR IGNORE` 落库（刷新 `last_message_*` 保证即时可查），**绝不推进 `head_covered_*` / `oldest_covered_*` / `last_swept_at` / `head_dirty`**，不覆盖已到达的 `cmd=301` 权威行，且后续 `cmd=301` 追齐时无损升级覆盖且不重复上报 `message.created`。
   - 多块部分失败或远端已确认但本地落库失败时，通过 `call.Fail(err, model.SendResult{Messages: delivered})` 保留原错误码与已送达消息 ID。
2. **通讯录补全（`im/spotlight/relation`）与独立退避**：
   - 在 Bootstrap 与 24 小时周期巡检中调用 `GET /aweme/v1/web/im/spotlight/relation/` 补全关注/互关联系人并更新目录；后台 `cmd=610` 刷新与 Spotlight 各自维护独立指数退避（`10s -> 5m`），空轮次或无关成功不重置退避，非鉴权失败绝不阻塞核心 `cmd=200`/`cmd=301` 同步。
3. **5 个只读扩展工具与非核心 403 二次确认**：
   - 新增 `notice.list`（含可选未读计数）、`history.list`、`watchlater.list`、`creator.works`（可配置 `DOUYIN_CREATOR_BASE_URL`，Cookie 兜底与回环免限速严格限定本机回环地址）、`creator.overview`（兼容字符串数字与 `option_list`）。
   - 非核心接口（Spotlight、5 个只读工具、`SendMessage`）收到 `ErrAuthExpired`（403）时，先通过 `profile/self` 交叉验证：仅当 `profile/self` 同时失效才切换全局 `auth_expired` 并上报 `channel.updated`；若会话仍有效则降级为可重试 `ErrDegraded`（503 `common.unavailable`），绝不拖停核心 IM 同步。

---

## 八、v2 多账号、可见性过滤与质量升级修订

1. **UID 级可见性过滤与首屏就绪语义**：
   - 支持按当前登录 `selfUID` 精确判定 `s:visible`（白名单 / `"0"` 广播）与 `s:invisible`（布尔或 UID 黑名单），兼容 `aweType=100140` 本地化群通知、无 `aweType` 加密图与红包消息；`session.list`/`session.get` 的 `IndexingState` 在首屏窗口建好后即报告 `indexed`，历史回溯按需懒加载。
2. **表情 `id=0` 缓存冲突修复**：`nonZeroStableID` 将 `""` 与 `"0"` 视为无效稳定 ID（覆盖表情及所有 `stableSourceKey` 调用点），不同 CDN 路径的 `id=0` 表情回落至去签名后的规范 URL，避免共享同一 `file_id`，同时保持 CDN 签名轮换命中同一缓存。
3. **版本门控重复系统通知过滤**：对带 `ios_filter_min_version`/`ios_filter_max_version`（按虚拟现代客户端 iOS `99.0.0` 点分数值比较）或双 iOS 边界为空且带 `android_filter_min_version`/`android_filter_max_version`（按 Android `999999` 数值比较）的系统/通知消息，越界旧版回退副本标记 `visible=0`，空边界通知保持可见。
4. **近实时同步加速（~5s 延迟）**：`DefaultPollInterval` 降至 `5s`（`MinPollInterval=2s`）、`DefaultActiveSweepInterval` 降至 `60s`；在已 Bootstrap 且非长时离线恢复态下，当 `cmd=200` 游标前移但未产出 `dirty` 信号时，立即对最近活跃的前 10 个会话（在 `ActiveWindow` 内、跳过 3 秒内刚巡检会话）执行有界快速 `cmd=301` 追齐并即时上报 `message.created`。
5. **单进程多账号 / 多 Channel 监督器**：单 `douyin-engine daemon` 内通过 `AccountSupervisor` 并发管理多个相互隔离的账号目录（`accounts/<accountID>/`），每个启用账号独立注册 `morning` Channel（`ChannelType: "douyin"`、`AccountID: accountID`、显示名 `label` / `nickname` / `"抖音"`）；支持 0 账号常驻、运行期热增删启停、离线只读诊断（`0500` 零 sidecar）与 `daemon.lock` 失败封闭保护。

---

## 九、v3 Telegram-Parity 与 `morning #23` 升级修订

1. **零孤儿分支自更新器与默认开发版本号**：
   - `internal/version.Version` 默认值改为 `"0.0.0-dev"`（未注入 `-ldflags` 时视为本地开发构建）；删除一次性探针目录 `cmd/probe/`。
   - `internal/updater.DefaultManifestURL` 切换为滚动 GitHub Release 清单地址 `https://github.com/vibeidle/morning-plugin-douyin/releases/download/engine-latest/engine-manifest.json`；`FetchManifest` 对 HTTP `404` 执行 1 次短退避重试（`1.5s`，严格响应 `ctx.Done()`），平滑跨越 `gh release upload --clobber` 替换窗口。
2. **`morning #23` 内置会话视图富 Payload 对齐**：
   - **`Session.Payload`（`content.SessionPayload`）**：在 `session.list`/`session.get` 填充 `chatType`（`direct`/`group`）、单聊 `handle`（`unique_id`）、`unreadCount`、群聊 `memberCount`，并与 `payload.douyin` 扩展字段无冲突共存。
   - **`Message.Payload`（`content.Payload`）**：
     - 分享链接 `link` 补齐 `kind`（`video`/`live`/`product`/`music`/`article`/`post`）、`author`（含 `media://` 头像）、`durationMs`、`aspectRatio`（竖屏视频 `< 1`）、`price`、`status`（`live`/`ended`/`scheduled`）及 `metrics`（`views`/`likes`/`comments`/`shares`/`viewers`/`sold`）。
     - 红包消息输出标准 `payment`（`kind: "red_packet"`、`amount`、`currency: "CNY"`、`note`）并保留可读降级文案 `[红包] ¥...`。
     - 用户名片 `contact` 补齐 `handle`、`description`、`kind: "user"`；合并转发 `forward` 补齐 `count` 与 `submessages`；撤回消息补齐 `meta.recalled = true`（兼容历史存量行）。
     - 群系统通知在保留可读降级 `content` 的同时解析结构化 `event`（`member_joined`/`member_left`/`member_removed`/`title_changed`）。
     - 消息读取路径统一补齐 `sender`（`handle`、`avatar`、`role: "owner"`），保留原有全部标准与 `douyin` 扩展字段。
   - **`StartMS` 同时间戳分页审计**：验证等时间戳多条消息在 `[start, end)` 前后翻页无重复、无死循环，并在 `message.list` 回溯循环中增加游标停滞防自旋保护。
3. **官方抖音内联表情实体映射（零版权资源入库）**：
   - 新增 `Client.EmojiList`（`GET /aweme/v1/web/emoji/list`）与线程安全 `EmojiRegistry`，由 `sync.Engine` 在启动及每 24h 非阻塞刷新（失败不阻塞同步且不标记 `degraded`），按 `source_key = "emoji:" + uri`、`kind = "emoji"`、`ext = "png"` 懒注册 `media_assets` 确定性 `file_id`（0 预下载，首次 `GET /files/*` 按需拉取，冷启动可从 SQLite 预热）。
   - 读取/转换 `MessageTypeText`（及 `quote.content`）时，精确按 `content.UTF16Range` 计算含多字节/代理对（如 emoji）的 UTF-16 偏移，附加 `Entity{Type: "emoji", Offset, Length, Image: "media://file_<id>.png"}`，保留纯文本 `[捂脸]` 以兼容搜索与 AI，且对存量 SQLite 消息立即追溯生效。
4. **Opus 最终门禁 3 项收尾**：
   - **退避重试韧性**：`AccountSupervisor` 退避触发的账号启动若遇临时故障（非 `ErrAccountMismatch`/`ErrAccountNotFound`），在释放 `starting` 句柄前原子续排下一级退避，不放弃自动恢复且与 `StopAccount` 零竞态。
   - **运行但离线体检告警**：账号 `running == true` 但 `online == false` 时，摘要自动暴露底层连接/注册错误，`ctl doctor` 的 `accounts` 检查与 `overall` 均报 `warn`。
   - **连续 `sessionid` 轮换防护**：`sync.Engine.ensureIdentity` 将校验上限提至 5 次，若第 5 次仍发生 `sessionid` 变更则清空缓存并失败封闭返回 `ErrDegraded`，绝不放行未校验上游请求。

---

## 十、Tier 1 能力对齐修订（Wave A + B + C，24 Tools，替代 §七纯文本发送限制）

在 §七–§九 基线之上（本节正式替代 §七第 1 条“仅支持纯文本发送”限制，并延续其 `version_ms=0` 临时回执与部分失败契约），通过纯 Go HTTP + Frontier WebSocket 补齐以下端到端能力：

1. **文件消息（`aweType=15001`）与分块解密（Wave A）**：
   - 归一化 `aweType=15001` 文件消息为 `model.MessageTypeFile`（SQLite 落库保留 `"[文件] <name>"` 以支持按文件名检索与会话预览，无文件名时为 `"[文件]"`；Channel 消息输出边界 `toModelMessage` 对与 `media[0].name` 重复的文件标题统一收敛为纯占位符 `"[文件]"`，兼容新旧存量库行；文件名保留在 `media[0].name`，并提取 `data_size`/`md5`/`skey`/`uri`/`format`），缓存前校验解密全长与 `data_size` 一致（拒绝缺尾文件、保留合法 0 字节空文件），且 `.mp4` 文件永不误升为 `MediaTypeVideo`。
   - 回源时通过 `GET /aweme/v1/web/im/file/meta/` 解析签名下载地址（CDN 白名单新增 `douyinstatic.com`，403 经 `confirmNonCoreAuthExpired` 二次确认），并支持 `aes256gcm-chunks` 256B 头 + 顺序 `[12B nonce][ct][16B tag]` 分块 AES-256-GCM 解密与按需缓存。
   - 对白名单 CDN 的 `http://` 链接（无 userinfo）在入库与下载前统一升级为 `https://`（`ValidateHopURL` 仍严格仅放行 HTTPS）；`handlePathError` 降级路径向 `stderr` 输出脱敏诊断日志；撤回控制空壳消息（含仅空白空 JSON 对象）统一 `visible=false` 避免双撤回行。
2. **图片 URI 重签与表情回应接收（Wave A）**：
   - 无 URL 或遇 CDN `403`/`410` 的图片优先调用 `POST {WebHJBaseURL}/aweme/v1/web/privacy/batch_build_image/`（403 经 `confirmNonCoreAuthExpired` 二次确认）重签高清原图 URL，下载成功后再写库并解密缓存；非鉴权失败回退至内嵌 `inline_pic` WebP，无缩略图时区分临时错误（可重试 502）与确认过期（`StatusExpired` 410）。
   - 解码 `MessageBody.f15`（`property_list`）并纳入消息指纹，将 `se:` 键映射为有序 `payload.reactions`，并在展示层用 `EmojiRegistry` 自动补全官方表情 `media://` 图标；回应变化通过 `UpsertConversationMessages` 触发 `message.updated` 事件。
3. **富消息发送与贴纸工具（Wave B）**：
   - `message.send`（工具声明 `timeoutSeconds=300` 以适配最大 50 MiB 慢上传）扩展支持 `text`（兼容 `morning` ChatPage 发出的 `type=""`/`"text"`/`"mixed"` 携带 `media[]` 与空文本附件块；以 `TrimSpace` 判定有无正文，空白无附件拒绝、空白有附件由首个附件承接引用；按总展开数 ≤100 依次发送，其中图片走 `aweType=2702`、其他附件如视频/文档走 `aweType=15001`）、`image`、`file`、`sticker` 及 `replyToMessageID` / 顶层 `anchorMessageID` 引用（`cmd=100` `f11` `ReferenceInfo` 与 `aweType=703`/`2702`/`15001`/`507`），严格要求规范十进制正 `int64` 消息 ID（拒绝前导零/`+` 号），在任意副作用前拒绝顶层 `anchorMessageID` 与 `contents[0].replyToMessageID` 冲突（同值自动合并）及引用已撤回消息（绝不泄露已撤回原文），并在附件读取与上传/查贴纸等前置网络跳之后、写 `cmd=100` 之前再次执行身份绑定校验。
   - 附件通过 `morning` SDK `OpenFile` 安全读取（上限 50 MiB，工具错误剥离私有签名 URL），经纯 Go AWS SigV4 4 步 Volcengine VOD/TOS 流水线（`im/upload/config/v2` → `ApplyUploadInner` → TOS `POST` + IEEE `Content-CRC32` → `CommitUploadInner`，禁止全部 HTTP 重定向、强制要求加密返回 `Encryption.Uri` 与 `Encryption.SecretKey`、严格校验上传主机且不带抖音 Cookie）加密上传，本地预热缓存遵守全局容量预算并在写入失败时保留已确认 `messageID` 同时通过 `SendResult.Data` 暴露非致命告警。
   - 新增 2 个只读贴纸工具：`sticker.list`（聚合 + 热门去重，忽略 `"0"` 零 ID 回落至规范 URL 路径）与 `sticker.search`（关键词检索）。
4. **Frontier WebSocket 实时推送、撤回与表情回应操作（Wave C）**：
   - 复用 `github.com/coder/websocket` 建立单连接单飞拨号（single-flight）且带重置代次守卫的纯 Go Frontier WebSocket（`wss://frontier-im.douyin.com/ws/v2`，禁止握手重定向、代理感知、20s `"hi"` 心跳、指数退避重连，测试指向非默认 `imapi` 时自动禁用防误连公网）。
   - 独立推送协程消费服务端 `cmd=500`（`NEW_MSG_NOTIFY`），不被慢 `cmd=200` 轮询阻塞，且跨退避保留未处理会话；在线时自动将兜底 HTTP 轮询放宽至 30s，断连后立刻恢复 5s 快速轮询，WS 故障不阻塞 HTTP 同步且不误判 `auth_expired`。
   - 解析 `cmd=610` `ConversationInfoV2.f4` 会话 `Ticket`（按凭据代次失效），持久化权威 `f9` `s:client_message_id` 供 `cmd=705` 复用，通过共享 Frontier WS 严格匹配 `cmd` 与内层 `seq` 发送 `cmd=702`（撤回）与 `cmd=705`（添加/移除表情回应，前置取票及重取票后均重验身份），新增 `message.recall` 与 `message.react` 两个工具（总计 24 个工具）并在成功后按长时离线抑制规则刷新本地会话头。
