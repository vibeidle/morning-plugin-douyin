(() => {
  const SVG_NS = "http://www.w3.org/2000/svg";
  const byId = id => document.getElementById(id);

  const VIEW_IDS = ["boot-view", "onboarding-view", "workspace-view"];
  const TABS = ["overview", "accounts", "storage"];
  const DOCK_BREAKPOINT = 960;
  const IDLE_POLL_MS = 60000;
  const TRANSITIONAL_POLL_MS = 2000;
  const REFRESH_EVENTS = new Set(["plugin.status.changed", "morning.config.changed", "morning.resync"]);
  const SYNC_READY_AUTH = new Set(["ready", "authenticated", "valid", "active", "degraded"]);
  const SIGNED_OUT_AUTH = new Set(["", "unconfigured", "auth_required", "cleared", "none"]);
  const PULSE_RANK = { success: 0, warning: 1, danger: 2, off: 3 };
  const PHASE_TONES = {
    running: "success", starting: "warning", restarting: "warning",
    stopping: "warning", backoff: "warning", stopped: "neutral", failed: "danger",
  };
  const ICON_SVG_DEFS = {
    user: ["M19 21v-2a4 4 0 0 0-4-4H9a4 4 0 0 0-4 4v2", { tag: "circle", cx: 12, cy: 7, r: 4 }],
  };

  /* ---------------- Parameterized EN / ZH-Hans Dictionary ---------------- */

  const COPY = {
    "brand.name": ["Douyin", "抖音"],
    "boot.loading": ["Loading Douyin status…", "正在读取抖音状态…"],
    "boot.failed": ["Failed to load", "读取失败"],
    "boot.copyDetails": ["Copy Details", "复制详情"],
    "boot.reasonFallback": ["Failed to load Douyin status.", "无法读取抖音引擎状态，请稍后重试。"],
    "common.retry": ["Retry", "重试"],
    "common.details": ["Details", "详情"],
    "common.collapse": ["Collapse", "收起"],
    "common.refresh": ["Refresh", "刷新"],
    "common.cancel": ["Cancel", "取消"],
    "common.done": ["Done", "完成"],
    "common.manualCopyAria": ["Manual copy", "手动复制"],
    "common.copied": ["Copied to clipboard.", "已复制到剪贴板。"],
    "common.copiedDiag": ["Diagnostics copied.", "详情已复制。"],
    "common.copiedCmd": ["Verification command copied.", "命令已复制。"],
    "common.copiedFailure": ["Diagnostic copied.", "诊断信息已复制。"],
    "common.bridgeUnavailable": ["Host call bridge is unavailable.", "当前环境无法调用后台服务。"],
    "common.opFailed": ["Operation failed. Please try again.", "操作失败，请稍后重试。"],
    "common.refreshFailed": ["Failed to refresh status.", "刷新状态失败。"],
    "onboarding.installTitle": ["Install Douyin Engine", "安装抖音引擎"],
    "onboarding.missingDesc": ["Standalone local engine that connects your Douyin accounts to morning", "引擎独立运行在本机，将抖音账号接入 morning"],
    "onboarding.targetVersion": ["Target Version", "目标版本"],
    "onboarding.manualSummary": ["Manual Installation", "手动安装"],
    "onboarding.pathsHeading": ["Standard Installation Paths (in search order)", "标准安装路径（按优先级查找）"],
    "onboarding.pathPrimary": ["Preferred", "首选路径"],
    "onboarding.pathDefault": ["Default", "默认路径"],
    "onboarding.pathFallback": ["Fallback", "环境回退"],
    "onboarding.pathInEnv": ["in PATH", "（PATH 中）"],
    "onboarding.checkCmdHeading": ["Terminal Verification Command", "终端检查命令"],
    "onboarding.copyCmd": ["Copy Command", "复制命令"],
    "onboarding.installBtn": ["Install", "安装"],
    "onboarding.recheckBtn": ["Re-check", "重新检查"],
    "nav.ariaLabel": ["Douyin navigation", "抖音导航"],
    "nav.openMenuAria": ["Open menu", "打开菜单"],
    "nav.menu": ["Menu", "菜单"],
    "tab.overview": ["Overview", "概览"],
    "tab.accounts": ["Accounts", "账号管理"],
    "tab.storage": ["Storage", "存储与清理"],
    "phase.running": ["Running", "运行中"],
    "phase.starting": ["Starting", "启动中"],
    "phase.restarting": ["Restarting", "重启中"],
    "phase.stopping": ["Stopping", "停止中"],
    "phase.backoff": ["Retrying", "重试中"],
    "phase.stopped": ["Stopped", "已停止"],
    "phase.failed": ["Failed", "运行异常"],
    "phase.unmanaged": ["Stopped", "未启动"],
    "foot.running": ["Engine Running", "引擎运行中"],
    "foot.starting": ["Engine Starting", "引擎启动中"],
    "foot.restarting": ["Engine Restarting", "引擎重启中"],
    "foot.stopping": ["Engine Stopping", "引擎停止中"],
    "foot.backoff": ["Engine Retrying", "引擎重试中"],
    "foot.stopped": ["Engine Stopped", "引擎已停止"],
    "foot.failed": ["Engine Error", "引擎异常"],
    "foot.unmanaged": ["Engine Stopped", "引擎已停止"],
    "engine.reading": ["Loading engine", "引擎读取中"],
    "engine.notChecked": ["Not checked yet", "尚未检查更新"],
    "engine.minVersionFallback": ["Installed engine version is below the minimum required by this plugin. Please update for full compatibility.", "当前引擎版本低于插件最低要求，请升级以保证功能兼容。"],
    "engine.minVersionDetail": ["Installed engine version {ver} is below the plugin minimum {min}. Please update for full compatibility.", "当前引擎版本 {ver} 低于插件最低要求 {min}，请升级以保证完整兼容。"],
    "engine.minVersionSub": ["Minimum required: {min}", "最低要求版本 {min}"],
    "engine.minVersionAction": ["Update Engine", "更新引擎"],
    "engine.checkUpdate": ["Check for Updates", "检查更新"],
    "engine.updateBtn": ["Update Engine", "更新引擎"],
    "engine.updateTo": ["Update to {ver}", "更新至 {ver}"],
    "engine.badgeDev": ["Dev Build", "开发版"],
    "engine.badgeUpdate": ["Update available", "可更新"],
    "engine.badgeOutdated": ["Outdated", "版本过低"],
    "engine.badgeLatest": ["Latest", "最新"],
    "engine.subAvailable": ["{ver} available", "{ver} 已发布"],
    "engine.subUpToDate": ["Up to date", "已是最新版本"],
    "engine.subLocalDev": ["Local dev build", "本地开发构建"],
    "engine.installing": ["Downloading and installing Douyin engine…", "正在下载并安装抖音引擎，请稍候…"],
    "engine.installed": ["Installed Douyin engine {ver}.", "已安装抖音引擎 {ver}。"],
    "engine.newVersionFound": ["New Douyin engine version {ver} available.", "发现抖音引擎新版本 {ver}。"],
    "engine.alreadyLatest": ["Douyin engine ({ver}) is already up to date.", "当前抖音引擎（{ver}）已是最新版本。"],
    "engine.updating": ["Downloading and updating Douyin engine…", "正在下载并更新抖音引擎…"],
    "engine.updatedRestarted": ["Douyin engine updated to {ver} and restarted.", "抖音引擎已更新至 {ver} 并自动重启。"],
    "engine.updated": ["Douyin engine updated to {ver}.", "抖音引擎已更新至 {ver}。"],
    "version.cardTitle": ["Engine Version", "引擎版本"],
    "daemon.cardTitle": ["Douyin Engine", "抖音引擎"],
    "daemon.subtitle": ["Standalone local engine managed by this plugin", "独立运行在本机的程序，由这个插件管理"],
    "daemon.detailsSummary": ["Phase, socket & local data directory", "运行阶段、控制通道与本地数据目录"],
    "daemon.digestWarnTitle": ["Plugin files updated", "插件文件已更新"],
    "daemon.digestWarnDesc": ['Approve the updated plugin version in morning\'s plugin details, or click "Restart" to reload the service.', "请先在 morning 插件详情页审批新版本，或点击「重启」重新加载服务。"],
    "daemon.copyFailure": ["Copy Diagnostic", "复制诊断"],
    "daemon.failureDiag": ["Last failure diagnostic: {err}", "最近失败诊断：{err}"],
    "daemon.unreachableDefault": ["Engine control channel is currently unreachable. Please refresh shortly or restart the service.", "引擎控制通道暂不可达，请稍候刷新或重启服务。"],
    "daemon.startingUnreachable": ["Engine is starting, but the control channel is not ready yet. Please refresh shortly.", "引擎已拉起，控制通道暂未就绪，请稍候刷新。"],
    "daemon.started": ["Douyin engine started.", "抖音引擎已启动。"],
    "daemon.stopped": ["Douyin engine stopped.", "抖音引擎已停止。"],
    "daemon.restarting": ["Douyin engine restarting.", "抖音引擎正在重启。"],
    "daemon.desiredRunning": ["Running", "保持运行"],
    "daemon.desiredStopped": ["Stopped", "已停止"],
    "daemon.reachable": ["Reachable", "已连接"],
    "daemon.disconnected": ["Disconnected", "未连接"],
    "daemon.morningConnected": ["Connected to morning", "已连接 morning"],
    "daemon.datadirManaged": ["Managed by morning", "由 morning 自动分配"],
    "path.ariaLabel": ["Engine connection pipeline", "引擎连接链路"],
    "path.accountsCap": ["Douyin Accounts", "抖音账号"],
    "path.connected": ["Connected", "已接入账号"],
    "path.notAdded": ["Not added", "未添加"],
    "path.nStopped": ["{n} stopped", "{n} 个已停止"],
    "path.nOnline": ["{n} online", "{n} 在线"],
    "path.ratioOnline": ["{on}/{total} online", "{on}/{total} 在线"],
    "path.enabledMsgs": ["{n} enabled · {msgs} messages", "已启用 {n} 个 · {msgs} 条消息"],
    "path.linkActive": ["Accounts active", "账号正在运行"],
    "path.linkInactive": ["No active accounts", "没有在线账号"],
    "path.linkMorningOn": ["Connected to morning", "已连接 morning"],
    "path.linkMorningOff": ["Not connected to morning", "未连接 morning"],
    "path.loadActive": ["{n} active", "{n} 个在线"],
    "path.loadError": ["Account error", "部分账号异常"],
    "path.loadWaitAdd": ["Waiting for accounts", "等待添加账号"],
    "path.loadWaitConn": ["Waiting for accounts", "等待账号连接"],
    "path.loadStarting": ["Starting service…", "正在启动服务…"],
    "path.loadStopped": ["Stopped", "未运行"],
    "path.loadStoppedSub": ["Start to connect accounts", "启动后自动接入账号"],
    "path.morningOn": ["Connected", "已连接"],
    "path.morningWait": ["Waiting", "等待账号"],
    "path.morningOff": ["Disconnected", "未连接"],
    "path.morningSynced": ["{n} account{s} synced", "{n} 个账号实时同步中"],
    "path.morningBridgeReady": ["Channel bridge ready", "通道连接已就绪"],
    "path.morningBroken": ["Account error, check Accounts", "部分账号异常，请检查账号管理"],
    "path.morningAuto": ["Connects automatically when accounts run", "账号运行后自动连接"],
    "overviewStorage.cardTitle": ["Local Storage", "本地存储"],
    "overviewStorage.loading": ["Loading storage stats…", "正在统计本地存储…"],
    "overviewStorage.unavailable": ["Storage stats unavailable", "存储统计暂不可用"],
    "overviewStorage.breakdown": ["Database {db} · Media {media}", "数据库 {db} · 媒体缓存 {media}"],
    "overviewStorage.manageBtn": ["Manage Storage", "管理存储"],
    "overviewAccounts.cardTitle": ["Accounts", "账号"],
    "overviewAccounts.manageBtn": ["Manage Accounts", "管理账号"],
    "overviewAccounts.empty": ["No accounts yet", "还没有接入账号"],
    "overviewAccounts.emptyHint": ['Click "Manage Accounts" to add your first Douyin account', "点击右侧「管理账号」添加第一个抖音账号"],
    "overviewAccounts.total": ["{n} account{s}", "共 {n} 个账号"],
    "overviewAccounts.online": ["{n} online", "{n} 个在线"],
    "overviewAccounts.pending": ["{n} pending", "{n} 个连接中"],
    "overviewAccounts.error": ["{n} error", "{n} 个异常"],
    "overviewAccounts.offline": ["{n} offline", "{n} 个已停用"],
    "overviewAccounts.summaryBadge": ["{n} account{s} · {on} online", "{n} 个账号 · {on} 个在线"],
    "overviewAccounts.msgs": ["{msgs} msgs", "{msgs} 条消息"],
    "action.start": ["Start", "启动"],
    "action.restart": ["Restart", "重启"],
    "action.stop": ["Stop", "停止"],
    "op.start": ["Enable", "启用"],
    "op.stop": ["Disable", "停用"],
    "op.restart": ["Reconnect", "重新连接"],
    "op.sync": ["Sync Now", "立即同步"],
    "op.clear-auth": ["Clear Auth", "清除登录"],
    "op.remove": ["Remove", "移除账号"],
    "kv.phase": ["Phase", "运行阶段"],
    "kv.desired": ["Desired State", "期望状态"],
    "kv.restarts": ["Restarts", "重启次数"],
    "kv.started": ["Started At", "启动时间"],
    "kv.control": ["Socket", "控制通道"],
    "kv.morning": ["morning Connection", "morning 连接"],
    "kv.datadir": ["Data Directory", "数据目录"],
    "time.uptimePrefix": ["Up ", "已运行 "],
    "time.expired": ["Expired", "已到期"],
    "time.ltOneDay": ["<1 day left", "不足 1 天"],
    "time.daysLeft": ["{d}d left", "剩余 {d} 天"],
    "acct.defaultName": ["Douyin Account", "抖音账号"],
    "acct.connDisabled": ["Disabled", "已停用"],
    "acct.connOnline": ["Online", "在线"],
    "acct.connConnecting": ["Connecting", "连接中"],
    "acct.connError": ["Error", "连接异常"],
    "acct.connOffline": ["Offline", "未连接"],
    "acct.authExpired": ["Auth Expired", "登录已失效"],
    "acct.authSignedOut": ["Signed Out", "未登录"],
    "acct.authExpiring": ["Expiring Soon", "即将到期"],
    "acct.authRetrying": ["Retrying", "同步重试中"],
    "acct.authOk": ["Authenticated", "登录正常"],
    "acct.nick": ["Nickname: {v}", "昵称：{v}"],
    "acct.uid": ["ID: {v}", "抖音号：{v}"],
    "acct.session": ["Session: {v}", "登录状态：{v}"],
    "acct.openChat": ["Open Chat", "打开聊天"],
    "acct.editMenu": ["Update Remark / Login", "更新备注 / 登录信息"],
    "acct.moreAria": ["More actions for {name}", "{name} 更多操作"],
    "acct.metricConvs": ["{n} conversations", "会话 {n}"],
    "acct.metricMsgs": ["{n} messages", "消息 {n}"],
    "acct.metricMedia": ["Media {v}", "媒体缓存 {v}"],
    "acct.metricSync": ["Last sync {v}", "最近同步 {v}"],
    "acct.expiredWarn": ['Login expired. Open the more menu and choose "Update Remark / Login" to refresh credentials.', "登录信息已失效，请在更多菜单中点击「更新备注 / 登录信息」重新粘贴。"],
    "acct.expiringWarn": ["Login expires soon ({v}). Refresh your credentials to avoid interruption.", "登录状态将在 {v} 后到期，建议尽快更新登录信息。"],
    "acct.syncErrHint": ["Recent sync encountered an issue. Try reconnecting or check details.", "该账号最近同步遇到异常，可尝试重新连接或稍后重试。"],
    "acct.editTitle": ['Update "{name}"', "更新账号「{name}」"],
    "acct.editLabel": ["Remark", "备注名称"],
    "acct.editLabelPlaceholder": ["Leave blank to use Douyin nickname", "留空将使用抖音昵称"],
    "acct.editRawLabel": ["New Login Info (optional; leave blank to only change remark)", "新的登录信息（可选，仅改备注时可留空）"],
    "acct.editRawPlaceholder": ["Paste Cookie, Copy as cURL, or exported JSON for this account", "粘贴同一抖音账号的 Cookie、Copy as cURL 或导出的 JSON"],
    "acct.editSave": ["Save Changes", "保存修改"],
    "acct.confirmRemove": ['Remove "{name}"? Login credentials are always cleared; local chat history is kept by default.', "确认移除账号「{name}」？移除时会清除登录信息，默认保留本地聊天记录。"],
    "acct.confirmClear": ['Clear login credentials for "{name}"? Local message history will be kept.', "确认清除账号「{name}」的登录信息？（保留本地历史消息）"],
    "acct.purgeLabel": ["Also purge local messages and media cache for this account", "同时清除该账号的本地聊天记录和缓存数据"],
    "acct.confirmRemoveBtn": ["Confirm Remove", "确认移除"],
    "acct.confirmClearBtn": ["Confirm Clear", "确认清除"],
    "acct.emptyTitle": ["No Douyin accounts yet", "还没有接入抖音账号"],
    "acct.emptyDesc": ['Click "Add Account" above and paste your browser login info to start using Douyin in morning.', "点击上方「添加账号」，粘贴浏览器登录信息即可开始在 morning 中收发消息。"],
    "acct.addedAutoStartErr": ['Account "{name}" saved, but auto-starting the engine failed: {err}', "账号「{name}」已保存，但自动启动引擎失败：{err}"],
    "acct.addedAutoStarted": ['Account "{name}" added and engine started.', "账号「{name}」已添加，引擎已自动启动。"],
    "acct.loginUpdated": ['Login credentials updated for "{name}".', "账号「{name}」的登录信息已更新。"],
    "acct.added": ['Account "{name}" added.', "账号「{name}」已添加。"],
    "acct.updated": ['Account "{name}" updated.', "账号「{name}」已更新。"],
    "acct.updateFailed": ["Update failed. Please try again.", "更新失败，请检查后重试。"],
    "acct.syncFailed": ["Sync failed. Check the account connection and try again.", "同步失败，请检查账号连接状态后重试。"],
    "acct.opDone": ['Action "{op}" completed for "{name}".', "账号「{name}」已完成{op}。"],
    "accounts.sectionTitle": ["Douyin Accounts", "抖音账号"],
    "accounts.subtitle": ["Connect one or more Douyin accounts to morning", "管理接入 morning 的一个或多个抖音账号"],
    "accounts.addBtn": ["Add Account", "添加账号"],
    "add.title": ["Add Douyin Account", "添加抖音账号"],
    "add.closeAria": ["Close add account form", "收起添加账号"],
    "add.desc": ["Paste your Douyin browser login info to connect an account. Credentials stay local and are never written to logs; the engine starts automatically if stopped.", "粘贴从浏览器获取的抖音登录信息即可接入账号。登录信息仅保存在本机，不会写入日志；添加成功后如引擎未运行会自动启动。"],
    "add.labelField": ["Remark (optional)", "备注名称（可选）"],
    "add.labelPlaceholder": ["e.g. Work Account", "例如：工作号、个人号"],
    "add.rawField": ["Login Info", "登录信息"],
    "add.rawHint": ['Supports Cookie string, browser "Copy as cURL", or exported cookie JSON.', "支持直接粘贴 Cookie、浏览器「Copy as cURL」或导出的 JSON。"],
    "add.rawPlaceholder": ["Paste Douyin web Cookie, Copy as cURL, or exported JSON", "粘贴抖音网页版 Cookie、Copy as cURL 或导出的 JSON"],
    "add.rawRequired": ["Please paste Douyin Cookie, Copy as cURL, or exported JSON.", "请先粘贴抖音 Cookie、Copy as cURL 或导出的 JSON。"],
    "add.submitBtn": ["Add Account", "确认添加"],
    "add.clearBtn": ["Clear", "清空"],
    "storage.sectionTitle": ["Storage & Cleanup", "存储与清理"],
    "storage.summaryDesc": ["View local database and media cache usage across accounts.", "统计本机各账号消息库与媒体缓存占用，按需清理缓存文件。"],
    "storage.total": ["Total Usage", "总占用"],
    "storage.db": ["Database", "数据库"],
    "storage.media": ["Media Cache", "媒体缓存"],
    "storage.cleanSectionTitle": ["Clean Media Cache", "清理媒体缓存"],
    "storage.cleanAccount": ["Account", "清理范围"],
    "storage.allAccounts": ["All Accounts", "全部账号"],
    "storage.cleanDesc": ["Removes locally cached images, videos, and audio files while keeping chat history and login state. Media reloads automatically when viewed.", "清理本地缓存的图片、视频和语音文件，保留历史消息文字与登录状态。后续查看媒体时会自动重新加载。"],
    "storage.confirmCleanBtn": ["Confirm Clean", "确认清理"],
    "storage.cleanBtn": ["Clean Media Cache", "清理媒体缓存"],
    "storage.noAccounts": ["No per-account storage data yet.", "暂无分账号存储数据。"],
    "storage.filesCount": [" ({n} files)", "（{n} 个文件）"],
    "storage.loadFailed": ["Failed to load storage statistics.", "读取存储统计失败。"],
    "storage.targetMissing": ['Account "{label}" no longer exists; cleanup confirmation was cancelled.', "账号「{label}」已不存在，已自动取消本次缓存清理确认。"],
    "storage.selectMissing": ["Selected account no longer exists. Please choose another scope.", "所选账号已不存在，请重新选择清理范围。"],
    "storage.confirmAll": ["Confirm cleaning media cache for all accounts?", "确认清理全部账号的媒体缓存？"],
    "storage.confirmOne": ['Confirm cleaning media cache for "{label}"?', "确认清理账号「{label}」的媒体缓存？"],
    "storage.cleanCancelled": ['Account "{label}" no longer exists; cleanup cancelled.', "账号「{label}」已不存在，已取消清理。"],
    "storage.cleanDone": ["Cleanup complete: removed {files} file(s), freed {bytes}.", "清理完成：删除 {files} 个缓存文件，释放 {bytes}。"],
  };

  const normalizeLocale = raw =>
    String(raw || window.morning?.context?.locale || (typeof navigator !== "undefined" ? navigator.language : "") || "en")
      .trim()
      .toLowerCase()
      .startsWith("zh")
      ? "zh-Hans"
      : "en";

  let currentLocale = normalizeLocale();

  function t(key, vars) {
    const pair = COPY[key];
    let text = pair ? pair[currentLocale === "zh-Hans" ? 1 : 0] ?? pair[0] : key;
    return vars ? text.replace(/\{(\w+)\}/g, (_, k) => (vars[k] !== undefined ? String(vars[k]) : "")) : text;
  }

  const plural = n => (n === 1 ? "" : "s");
  const getTabTitle = tab => t(`tab.${tab}`) || t("tab.overview");
  const getPhaseMeta = phase => [t(COPY[`phase.${phase}`] ? `phase.${phase}` : "phase.unmanaged"), PHASE_TONES[phase] || "neutral"];
  const getAccountActionLabel = op => (COPY[`op.${op}`] ? t(`op.${op}`) : op);

  function applyStaticTranslations() {
    if (document.documentElement) {
      document.documentElement.lang = currentLocale;
      document.documentElement.setAttribute?.("lang", currentLocale);
    }
    for (const node of document.querySelectorAll("[data-i18n]")) if (node.dataset.i18n) setText(node, t(node.dataset.i18n));
    for (const node of document.querySelectorAll("[data-i18n-placeholder]")) if (node.dataset.i18nPlaceholder) node.setAttribute("placeholder", t(node.dataset.i18nPlaceholder));
    for (const node of document.querySelectorAll("[data-i18n-aria-label]")) if (node.dataset.i18nAriaLabel) node.setAttribute("aria-label", t(node.dataset.i18nAriaLabel));
    setText(byId("narrow-title"), getTabTitle(activeTab));
    const detailsBtn = byId("btn-daemon-details");
    const detailsPanel = byId("daemon-details-panel");
    if (detailsBtn && detailsPanel) setText(detailsBtn, t(detailsPanel.hidden ? "common.details" : "common.collapse"));
  }

  /* ---------------- UI State ---------------- */

  let status = null, bootError = null, activeTab = "overview", addOpen = false;
  let busy = false, reading = false, pendingRefresh = false, isDocked = true;
  let lastHeaderSignature = null, noticeTimer = null, pollTimer = null, pollIntervalMs = 0;
  let hostVisible = window.morning?.visibility !== "hidden";
  let effectiveVisible = !document.hidden && hostVisible;
  let lastKnownAccounts = [], selectedCleanAccount = "", cleanConfirmTarget = null;
  let storageData = null, storageLoading = false, storageFailed = false, storageReqSeq = 0;
  let installPreview = { loading: false, fetched: false, version: "", platform: "", unsupportedMessage: "" };
  let engineUpdateInfo = null, editingAccountId = null, editDraft = null, pendingAccountConfirm = null;

  /* ---------------- DOM & Formatting Helpers ---------------- */

  function el(tag, attrs = {}, ...children) {
    const node = document.createElement(tag);
    for (const [k, v] of Object.entries(attrs)) {
      if (v === undefined || v === null || v === false) continue;
      if (k === "class") node.className = v;
      else if (k === "text") node.textContent = v;
      else node.setAttribute(k, v === true ? "" : String(v));
    }
    for (const child of children) if (child != null && child !== false) node.append(child);
    return node;
  }

  const mkBtn = (variant, attrs, ...children) =>
    el("button", { type: "button", class: "mk-btn", "data-variant": variant, "data-size": "sm", ...attrs }, ...children);

  function makeUiSvg(name, size = 14, cls = "") {
    const svg = document.createElementNS(SVG_NS, "svg");
    for (const [k, v] of [
      ["viewBox", "0 0 24 24"], ["width", size], ["height", size], ["fill", "none"],
      ["stroke", "currentColor"], ["stroke-width", "2"], ["stroke-linecap", "round"],
      ["stroke-linejoin", "round"], ["aria-hidden", "true"], ...(cls ? [["class", cls]] : []),
    ]) svg.setAttribute(k, String(v));
    for (const item of ICON_SVG_DEFS[name] || []) {
      const node = document.createElementNS(SVG_NS, typeof item === "string" ? "path" : item.tag);
      if (typeof item === "string") node.setAttribute("d", item);
      else for (const [k, v] of Object.entries(item)) if (k !== "tag") node.setAttribute(k, String(v));
      svg.append(node);
    }
    return svg;
  }

  const setText = (node, text) => { if (node && node.textContent !== text) node.textContent = text; };
  const showView = activeId => { for (const id of VIEW_IDS) { const n = byId(id); if (n) n.hidden = id !== activeId; } };
  const normalizeVer = raw => (typeof raw === "string" ? raw.trim().replace(/^v/i, "") : "");
  const isDevEngineVersion = raw => /^0\.0\.0-dev(?:[.+_-].*)?$/i.test(normalizeVer(raw));
  const stripDouyinPrefix = name => String(name || "").trim().replace(/^抖音\s*[·•\-:]\s*/, "").trim();

  function formatVer(raw) {
    const v = normalizeVer(raw);
    return !v ? "—" : v.startsWith("(") || /^[0-9a-f]{7,40}$/i.test(v) ? v : `v${v}`;
  }

  function compareCoreSemVer(a, b) {
    const parse = raw => {
      const parts = String(raw || "").trim().replace(/^v/i, "").split(/[-+]/)[0].split(".").map(n => Number.parseInt(n, 10));
      return parts.length === 3 && parts.every(n => Number.isInteger(n) && n >= 0) ? parts : null;
    };
    const pa = parse(a), pb = parse(b);
    if (!pa || !pb) return 0;
    for (let i = 0; i < 3; i++) if (pa[i] !== pb[i]) return pa[i] < pb[i] ? -1 : 1;
    return 0;
  }

  function formatBytes(bytes) {
    let val = Number(bytes), idx = 0;
    if (!Number.isFinite(val) || val <= 0) return "0 B";
    const units = ["B", "KB", "MB", "GB", "TB"];
    while (val >= 1024 && idx < units.length - 1) { val /= 1024; idx++; }
    return idx === 0 ? `${Math.round(val)} B` : `${val.toFixed(val >= 100 ? 0 : 1)} ${units[idx]}`;
  }

  function formatTimestamp(iso) {
    if (!iso) return "—";
    const ms = Date.parse(iso);
    if (Number.isNaN(ms)) return String(iso);
    const d = new Date(ms), pad = n => String(n).padStart(2, "0");
    return `${d.getFullYear()}-${pad(d.getMonth() + 1)}-${pad(d.getDate())} ${pad(d.getHours())}:${pad(d.getMinutes())}:${pad(d.getSeconds())}`;
  }

  function formatUptime(startedAt) {
    if (!startedAt) return "";
    const startMs = Date.parse(startedAt);
    if (Number.isNaN(startMs)) return "";
    const totalMin = Math.floor(Math.max(0, (Date.now() - startMs) / 1000) / 60);
    const prefix = t("time.uptimePrefix");
    if (totalMin < 1) return `${prefix}<1m`;
    const days = Math.floor(totalMin / 1440), hours = Math.floor((totalMin % 1440) / 60), mins = totalMin % 60;
    return days > 0 ? `${prefix}${days}d ${hours}h` : hours > 0 ? `${prefix}${hours}h${mins > 0 ? ` ${mins}m` : ""}` : `${prefix}${mins}m`;
  }

  function formatRemainingDays(days) {
    if (typeof days !== "number" || !Number.isFinite(days)) return "";
    if (days <= 0) return t("time.expired");
    return days < 1 ? t("time.ltOneDay") : t("time.daysLeft", { d: Math.round(days * 10) / 10 });
  }

  const getKnownAccounts = () => (status?.ok !== false && Array.isArray(status?.accounts) ? status.accounts : lastKnownAccounts);
  const resolveAccountTitle = acc => (!acc ? t("acct.defaultName") : stripDouyinPrefix(acc.label || acc.nickname || acc.displayName || acc.id || "") || acc.id || t("acct.defaultName"));
  const resolveAccountLabelById = id => { const acc = getKnownAccounts().find(a => a.id === id); return acc ? resolveAccountTitle(acc) : id; };

  function getAccountConnectionMeta(acc) {
    if (acc.enabled === false) return [t("acct.connDisabled"), "neutral"];
    if (acc.online) return [t("acct.connOnline"), "success"];
    if (acc.running) return [t("acct.connConnecting"), "warning"];
    return acc.lastError ? [t("acct.connError"), "danger"] : [t("acct.connOffline"), "neutral"];
  }

  function getAccountAuthMeta(acc) {
    const st = String(acc.authState || "").toLowerCase();
    const days = typeof acc.remainingDays === "number" && Number.isFinite(acc.remainingDays) ? acc.remainingDays : null;
    if (st === "auth_expired" || st === "expired" || (days !== null && days <= 0)) return [t("acct.authExpired"), "danger"];
    if (SIGNED_OUT_AUTH.has(st)) return [t("acct.authSignedOut"), "neutral"];
    if (days !== null && days < 7) return [t("acct.authExpiring"), "warning"];
    return st === "degraded" ? [t("acct.authRetrying"), "warning"] : [t("acct.authOk"), "success"];
  }

  function getAccountPulseTone(acc) {
    if (!acc || acc.enabled === false) return "off";
    const [, authTone] = getAccountAuthMeta(acc);
    if (authTone === "danger" || acc.lastError) return "danger";
    if (acc.online) return "success";
    return acc.running || authTone === "warning" ? "warning" : "off";
  }

  function isAccountSyncReady(acc) {
    if (!status?.serviceRunning || !acc || acc.enabled === false || !acc.running || !acc.online) return false;
    const days = typeof acc.remainingDays === "number" && Number.isFinite(acc.remainingDays) ? acc.remainingDays : null;
    return (days === null || days > 0) && SYNC_READY_AUTH.has(String(acc.authState || "").toLowerCase());
  }

  function dismissCleanConfirm() {
    cleanConfirmTarget = null;
    const box = byId("storage-clean-confirm");
    if (box) box.hidden = true;
  }

  function reconcileCleanConfirmTarget(availableIds) {
    if (!cleanConfirmTarget || cleanConfirmTarget.all || availableIds.has(cleanConfirmTarget.accountId)) return;
    const label = cleanConfirmTarget.label;
    dismissCleanConfirm();
    notify(t("storage.targetMissing", { label }), "warning");
  }

  function syncAccountActionDisabledState() {
    const list = byId("accounts-list");
    if (!list) return;
    const accountsById = new Map(getKnownAccounts().map(a => [a.id, a]));
    for (const btn of list.querySelectorAll("button[data-action]")) {
      const action = btn.dataset.action;
      if (action === "account-op") {
        btn.disabled = btn.dataset.op === "sync" ? busy || !isAccountSyncReady(accountsById.get(btn.dataset.accountId)) : busy;
      } else if (action === "account-update-submit" || action === "account-confirm-exec") {
        btn.disabled = busy;
      }
    }
  }

  function clearNotice() {
    clearTimeout(noticeTimer);
    noticeTimer = null;
    for (const id of ["notice", "onboarding-notice"]) {
      const node = byId(id);
      if (!node) continue;
      node.hidden = true;
      node.textContent = "";
      node.dataset.tone = "neutral";
    }
  }

  function notify(text, tone = "neutral") {
    const target = byId(status?.installed ? "notice" : "onboarding-notice");
    if (!target) return;
    target.textContent = String(text || "");
    target.dataset.tone = tone;
    target.hidden = false;
    clearTimeout(noticeTimer);
    noticeTimer = setTimeout(() => { target.hidden = true; }, 6000);
  }

  function setPanelError(id, message) {
    const box = byId(id);
    if (!box) return;
    box.hidden = !message;
    box.textContent = message || "";
    if (id === "storage-error") { const wrap = byId("storage-error-wrap"); if (wrap) wrap.hidden = box.hidden; }
  }

  async function call(name, input = {}) {
    if (typeof window.morning?.call !== "function") throw new Error(t("common.bridgeUnavailable"));
    const result = await window.morning.call(name, input);
    if (result?.ok === false) {
      const { error, code, detail, hint, exitCode } = result;
      throw Object.assign(new Error(error || t("common.opFailed")), { code, detail, hint, exitCode });
    }
    return result;
  }

  async function copyText(text, successMsg = t("common.copied")) {
    if (!text) return;
    try {
      if (typeof window.morning?.ui?.copyText === "function") { await window.morning.ui.copyText(text); return notify(successMsg, "success"); }
      if (navigator.clipboard?.writeText) { await navigator.clipboard.writeText(text); return notify(successMsg, "success"); }
    } catch {}
    const box = byId("manual-copy"), area = byId("selected-text");
    if (box && area) { area.value = text; box.hidden = false; area.focus(); area.select(); }
  }

  function applyLocale(rawLocale) {
    const next = normalizeLocale(rawLocale);
    if (next === currentLocale) return;
    currentLocale = next;
    applyStaticTranslations();
    renderAll();
  }

  /* ---------------- Host Header & Responsive Layout ---------------- */

  function syncHostHeader() {
    const setHeader = window.morning?.ui?.setHeader;
    if (typeof setHeader !== "function") return;
    const spec = status?.installed ? { title: getTabTitle(activeTab) } : {};
    const sig = JSON.stringify(spec);
    if (sig === lastHeaderSignature) return;
    lastHeaderSignature = sig;
    try { setHeader(spec)?.catch?.(() => {}); } catch {}
  }

  function measureDocked() {
    const pane = byId("workspace-view");
    const width = pane && !pane.hidden && typeof pane.getBoundingClientRect === "function" ? pane.getBoundingClientRect().width : 0;
    if (width > 0) return width >= DOCK_BREAKPOINT;
    try { if (typeof window.matchMedia === "function") return window.matchMedia(`(min-width: ${DOCK_BREAKPOINT}px)`).matches; } catch {}
    return (window.innerWidth || DOCK_BREAKPOINT) >= DOCK_BREAKPOINT;
  }

  function setSplitSidebarOpen(open) {
    const pane = byId("workspace-view");
    if (!pane) return;
    if (typeof pane.setSidebarOpen === "function") pane.setSidebarOpen(Boolean(open));
    else pane.setAttribute("sidebar-open", String(Boolean(open)));
  }

  function syncLayoutMode(force) {
    const nextDocked = measureDocked();
    if (!force && nextDocked === isDocked) return;
    isDocked = nextDocked;
    const narrow = byId("narrow-topbar");
    if (narrow) narrow.hidden = isDocked;
    if (isDocked) setSplitSidebarOpen(true);
  }

  function selectTab(tab) {
    if (!TABS.includes(tab)) return;
    activeTab = tab;
    clearNotice();
    for (const btn of byId("sidebar-nav")?.querySelectorAll("button[data-nav]") || []) {
      if (btn.dataset.nav === tab) btn.setAttribute("aria-current", "page");
      else btn.removeAttribute("aria-current");
    }
    for (const panel of document.querySelectorAll("[data-panel]")) panel.hidden = panel.dataset.panel !== tab;
    setText(byId("narrow-title"), getTabTitle(tab));
    if (!isDocked) setSplitSidebarOpen(false);
    syncHostHeader();
    if (tab === "storage" && status?.installed) void loadStorageStats({ silent: true });
  }

  function setAddOpen(open) {
    addOpen = Boolean(open);
    const card = byId("add-account-card");
    if (card) card.hidden = !addOpen;
    byId("btn-toggle-add")?.setAttribute("aria-expanded", String(addOpen));
    setPanelError("add-account-error", "");
    const rawInput = byId("add-raw-input");
    rawInput?.removeAttribute("aria-invalid");
    if (!addOpen && rawInput) rawInput.value = "";
    else if (addOpen) rawInput?.focus();
  }

  /* ---------------- Onboarding Preview ---------------- */

  async function fetchInstallPreview() {
    if (installPreview.loading || installPreview.fetched) return;
    installPreview.loading = true;
    try {
      const res = await call("engine-install", { checkOnly: true });
      installPreview = {
        loading: false, fetched: true,
        version: typeof res?.version === "string" ? res.version.trim() : "",
        platform: typeof res?.platform === "string" ? res.platform.trim() : "",
        unsupportedMessage: "",
      };
    } catch (error) {
      installPreview = {
        loading: false, fetched: true, version: "", platform: "",
        unsupportedMessage: error?.code === "unsupported_platform" && error.message ? error.message : "",
      };
    }
    if (status?.installed === false) renderOnboarding();
  }

  function renderOnboarding() {
    if (!installPreview.fetched && !installPreview.loading) void fetchInstallPreview();
    const unsupported = Boolean(installPreview.unsupportedMessage);
    const hasVer = !unsupported && Boolean(installPreview.version);
    const unsupportedBox = byId("install-unsupported");
    if (unsupportedBox) {
      unsupportedBox.hidden = !unsupported;
      if (unsupported) setText(unsupportedBox, installPreview.unsupportedMessage);
    }
    const installBtn = byId("btn-engine-install");
    if (installBtn) installBtn.hidden = unsupported;
    const previewBox = byId("install-preview");
    if (previewBox) {
      previewBox.hidden = !hasVer;
      if (hasVer) {
        const ver = formatVer(installPreview.version);
        setText(byId("install-preview-text"), installPreview.platform ? `douyin-engine ${ver} · ${installPreview.platform}` : `douyin-engine ${ver}`);
      }
    }
  }

  /* ---------------- Rendering ---------------- */

  function renderSidebarMeta() {
    const svc = status?.service || null;
    const phase = svc?.phase || (status?.serviceRunning ? "running" : "stopped");
    const hasErr = phase === "failed" || Boolean(svc?.failure) || status?.ok === false;
    const [phaseLabel, baseTone] = getPhaseMeta(phase);
    const tone = hasErr ? "danger" : baseTone;
    const footKey = hasErr ? "foot.failed" : COPY[`foot.${phase}`] ? `foot.${phase}` : "foot.stopped";

    for (const id of ["sidebar-engine-dot", "narrow-engine-badge", "narrow-engine-dot"]) {
      const n = byId(id);
      if (n) n.dataset.tone = tone;
    }
    setText(byId("sidebar-engine-text"), t(footKey));
    const ver = formatVer(status?.engineVersion || status?.version);
    setText(byId("sidebar-engine-ver"), ver === "—" ? "" : ver);
    setText(byId("narrow-engine-label"), hasErr ? t("phase.failed") : phaseLabel);

    const accounts = getKnownAccounts();
    const warnTone = accounts.some(a => getAccountPulseTone(a) === "danger") ? "danger" : accounts.some(a => getAccountPulseTone(a) === "warning") ? "warning" : "";
    const acctDot = byId("nav-accounts-dot");
    if (acctDot) { acctDot.hidden = !warnTone; if (warnTone) acctDot.dataset.tone = warnTone; }
    const acctCount = byId("nav-accounts-count");
    if (acctCount) { acctCount.hidden = accounts.length === 0; setText(acctCount, String(accounts.length)); }
  }

  function renderEnginePipeline(running, phase, uptimeText) {
    const accounts = getKnownAccounts();
    const enabledCount = accounts.filter(a => a.enabled !== false).length;
    const onlineCount = accounts.filter(a => a.online).length;
    const hasBroken = accounts.some(a => getAccountPulseTone(a) === "danger");

    const listEl = byId("engine-accounts-list");
    if (listEl) {
      const summaryRight =
        accounts.length === 0 ? t("path.notAdded")
          : !running && onlineCount === 0 ? t("path.nStopped", { n: accounts.length })
          : onlineCount > 0 ? (onlineCount === accounts.length ? t("path.nOnline", { n: onlineCount }) : t("path.ratioOnline", { on: onlineCount, total: accounts.length }))
          : hasBroken ? t("acct.connError") : t("path.ratioOnline", { on: 0, total: accounts.length });
      const totalMsgs = typeof status?.totalMessages === "number"
        ? status.totalMessages : accounts.reduce((sum, a) => sum + Number(a.dbStats?.messages || 0), 0);

      listEl.replaceChildren(
        el("div", { class: "flex-line", style: "font-size: 13px; min-height: 22px" },
          el("span", { class: onlineCount > 0 ? "t-pass" : "t-skip" }, makeUiSvg("user", 15)),
          el("span", { style: "white-space: nowrap", text: t("path.connected") }),
          el("span", { class: "grow cut note num", style: "text-align: right", text: summaryRight })),
        el("div", { class: "flex-line note num", style: "min-height: 20px" },
          el("span", { class: "cut", text: t("path.enabledMsgs", { n: enabledCount, msgs: totalMsgs.toLocaleString() }) })),
      );
    }

    const flowing = running && onlineCount > 0;
    const morningConn = running && (Boolean(status?.morningConnected) || onlineCount > 0);
    for (const [id, on, onKey, offKey] of [
      ["engine-link-a", flowing, "path.linkActive", "path.linkInactive"],
      ["engine-link-b", morningConn, "path.linkMorningOn", "path.linkMorningOff"],
    ]) {
      const link = byId(id);
      if (link) { link.dataset.on = on ? "1" : "0"; link.setAttribute("aria-label", t(on ? onKey : offKey)); }
    }

    const [phaseLabel] = getPhaseMeta(phase);
    const loadVal = running ? t("path.loadActive", { n: onlineCount }) : phase === "starting" || phase === "restarting" ? phaseLabel : t("path.loadStopped");
    const loadSub = running
      ? uptimeText || (onlineCount > 0 ? t("phase.running") : hasBroken ? t("path.loadError") : t(accounts.length === 0 ? "path.loadWaitAdd" : "path.loadWaitConn"))
      : phase === "starting" || phase === "restarting" ? t("path.loadStarting") : t("path.loadStoppedSub");
    const morningVal = morningConn ? t("path.morningOn") : running && !hasBroken && accounts.length === 0 ? t("path.morningWait") : t("path.morningOff");
    const morningSub = morningConn
      ? (onlineCount > 0 ? t("path.morningSynced", { n: onlineCount, s: plural(onlineCount) }) : t("path.morningBridgeReady"))
      : hasBroken ? t("path.morningBroken") : t("path.morningAuto");

    for (const [id, text] of [
      ["engine-node-load", loadVal], ["engine-node-load-text", loadSub],
      ["engine-node-morning", morningVal], ["engine-node-morning-text", morningSub],
    ]) setText(byId(id), text);
  }

  function renderDaemonSection() {
    const svc = status?.service || null;
    const phase = svc?.phase || (status?.serviceRunning ? "running" : "stopped");
    const [phaseLabel, phaseTone] = getPhaseMeta(phase);
    const running = phase === "running";
    const active = running || phase === "starting" || phase === "restarting";

    const emblem = byId("engine-emblem");
    if (emblem) emblem.dataset.on = running && status?.ok !== false ? "1" : "0";
    byId("daemon-phase-badge").dataset.tone = phaseTone;
    byId("daemon-phase-dot").dataset.tone = phaseTone;
    setText(byId("daemon-phase-label"), phaseLabel);

    for (const [id, hide, dis] of [
      ["btn-daemon-start", active, busy || active],
      ["btn-daemon-stop", !active, busy || !active],
      ["btn-daemon-restart", !active, busy || !active],
    ]) { const b = byId(id); b.hidden = hide; b.disabled = dis; }

    const uptimeText = active ? formatUptime(svc?.startedAt) : "";
    const uptimeEl = byId("daemon-uptime");
    if (uptimeEl) { setText(uptimeEl, uptimeText); uptimeEl.hidden = !uptimeText; }

    const digestWarn = byId("daemon-digest-warn");
    digestWarn.hidden = svc?.digestMismatch !== true;

    const failureBox = byId("daemon-failure-box");
    failureBox.hidden = !svc?.failure;
    if (svc?.failure) setText(byId("daemon-failure-text"), t("daemon.failureDiag", { err: svc.failure }));

    const unreachableBox = byId("daemon-unreachable-box");
    const unreachableMsg = status?.ok === false && status?.error
      ? status.error
      : phase === "running" && status?.controlSocketReachable === false ? t("daemon.startingUnreachable") : "";
    unreachableBox.hidden = !unreachableMsg;
    if (unreachableMsg) setText(byId("daemon-unreachable-text"), unreachableMsg);

    const versionRaw = status?.engineVersion || status?.version || "";
    const devBuild = isDevEngineVersion(versionRaw);
    const outdated = Boolean(
      !devBuild && (status?.engineOutdated === true || (versionRaw && status?.minEngineVersion && compareCoreSemVer(versionRaw, status.minEngineVersion) < 0)),
    );
    const minWarn = byId("engine-min-version-warn");
    if (byId("btn-engine-min-update")) byId("btn-engine-min-update").disabled = busy;
    if (minWarn) {
      minWarn.hidden = !outdated;
      if (outdated) setText(byId("engine-min-version-text"), t("engine.minVersionDetail", { ver: formatVer(versionRaw), min: formatVer(status.minEngineVersion) }));
    }
    const errorWrap = byId("engine-error-wrap");
    if (errorWrap) errorWrap.hidden = Boolean(minWarn.hidden && digestWarn.hidden && failureBox.hidden && unreachableBox.hidden);

    renderEnginePipeline(running, phase, uptimeText);

    const anyOnline = getKnownAccounts().some(a => a.online);
    const desiredText = svc?.desiredState === "running" ? t("daemon.desiredRunning") : svc?.desiredState === "stopped" ? t("daemon.desiredStopped") : "—";
    for (const [id, text] of [
      ["kv-phase", phaseLabel], ["kv-desired", desiredText],
      ["kv-restarts", svc ? String(svc.restartCount ?? 0) : "0"], ["kv-started", formatTimestamp(svc?.startedAt)],
      ["kv-control", status?.controlSocketReachable ? status?.controlSock || t("daemon.reachable") : t("daemon.disconnected")],
      ["kv-morning", running && (Boolean(status?.morningConnected) || anyOnline) ? t("daemon.morningConnected") : t("daemon.disconnected")],
      ["kv-datadir", status?.dataDir || t("daemon.datadirManaged")], ["kv-version", formatVer(versionRaw)],
    ]) setText(byId(id), text);

    const checkBtn = byId("btn-engine-check"), recheckBtn = byId("btn-engine-recheck");
    if (checkBtn) checkBtn.disabled = busy;
    if (recheckBtn) recheckBtn.disabled = busy;

    const hasUpdate = Boolean(engineUpdateInfo?.updateAvailable && engineUpdateInfo?.latestVersion);
    const badgeSpec = devBuild ? ["neutral", t("engine.badgeDev")]
      : hasUpdate ? ["warning", t("engine.badgeUpdate")]
      : outdated ? ["warning", t("engine.badgeOutdated")]
      : engineUpdateInfo && engineUpdateInfo.ok !== false ? ["success", t("engine.badgeLatest")] : null;
    const versionBadge = byId("version-badge");
    if (versionBadge) {
      versionBadge.hidden = !badgeSpec;
      if (badgeSpec) { versionBadge.dataset.tone = badgeSpec[0]; setText(versionBadge, badgeSpec[1]); }
    }

    const showApply = hasUpdate || outdated;
    const applyBtn = byId("btn-engine-apply");
    if (applyBtn) {
      applyBtn.hidden = !showApply;
      applyBtn.disabled = busy;
      setText(applyBtn, hasUpdate ? t("engine.updateTo", { ver: formatVer(engineUpdateInfo.latestVersion) }) : t("engine.updateBtn"));
    }
    if (checkBtn) checkBtn.hidden = showApply;
    setText(
      byId("engine-update-status"),
      hasUpdate ? t("engine.subAvailable", { ver: formatVer(engineUpdateInfo.latestVersion) })
        : outdated ? t("engine.minVersionSub", { min: formatVer(status.minEngineVersion) })
        : engineUpdateInfo && engineUpdateInfo.ok !== false ? t("engine.subUpToDate")
        : devBuild ? t("engine.subLocalDev") : t("engine.notChecked"),
    );
    renderSidebarMeta();
  }

  function renderStorageBar(barEl, dbBytes, mediaBytes) {
    if (!barEl) return;
    const db = Math.max(0, Number(dbBytes) || 0), media = Math.max(0, Number(mediaBytes) || 0), sum = db + media;
    if (sum <= 0) return barEl.replaceChildren();
    const dbPct = db > 0 ? Math.max(2, Math.round((db / sum) * 100)) : 0;
    const parts = [];
    for (const [bytes, cls, pct, other] of [[db, "c-db", dbPct, media], [media, "c-media", Math.max(2, 100 - dbPct), db]]) {
      if (bytes <= 0) continue;
      const node = el("i", { class: cls });
      node.style.width = `${other > 0 ? Math.min(98, pct) : 100}%`;
      parts.push(node);
    }
    barEl.replaceChildren(...parts);
  }

  function deriveOverviewStorage() {
    if (storageData) {
      const db = Number(storageData.dbBytes || 0), media = Number(storageData.mediaCacheBytes || 0);
      return { db, media, total: typeof storageData.totalBytes === "number" ? storageData.totalBytes : db + media };
    }
    if (!status || status.ok === false) return null;
    if (status.storageStatsAvailable === false) return null;
    if ((status.serviceRunning || status.service?.phase === "running") && status.controlSocketReachable === false) return null;
    const accounts = getKnownAccounts();
    if (accounts.some(a => a?.statsAvailable === false || (typeof a?.lastError === "string" && a.lastError.includes("service_unreachable")))) return null;
    const db = accounts.reduce((sum, a) => sum + Number(a.dbStats?.sizeBytes || 0), 0);
    const media = typeof status?.totalMediaCacheBytes === "number"
      ? status.totalMediaCacheBytes : accounts.reduce((sum, a) => sum + Number(a.dbStats?.mediaCacheBytes || 0), 0);
    return { db, media, total: db + media };
  }

  function renderOverviewStorageCard() {
    const totalEl = byId("overview-storage-total"), barEl = byId("overview-storage-bar"), subEl = byId("overview-storage-breakdown");
    if (!totalEl || !subEl) return;
    const summary = deriveOverviewStorage();
    if (summary) {
      setText(totalEl, formatBytes(summary.total));
      renderStorageBar(barEl, summary.db, summary.media);
      setText(subEl, t("overviewStorage.breakdown", { db: formatBytes(summary.db), media: formatBytes(summary.media) }));
    } else {
      setText(totalEl, "—");
      renderStorageBar(barEl, 0, 0);
      setText(subEl, t(storageLoading ? "overviewStorage.loading" : "overviewStorage.unavailable"));
    }
  }

  function renderOverviewAccountsCard() {
    const accounts = getKnownAccounts();
    const counts = { success: 0, warning: 0, danger: 0, off: 0 };
    for (const acc of accounts) counts[getAccountPulseTone(acc)]++;

    const badge = byId("accounts-summary-badge");
    if (badge) {
      badge.hidden = accounts.length === 0;
      if (accounts.length > 0) {
        badge.dataset.tone = counts.success > 0 ? "success" : "neutral";
        setText(badge, t("overviewAccounts.summaryBadge", { n: accounts.length, s: plural(accounts.length), on: counts.success }));
      }
    }

    const summary = accounts.length === 0 ? t("overviewAccounts.empty") : [
      t("overviewAccounts.total", { n: accounts.length, s: plural(accounts.length) }),
      ...[["success", "online"], ["warning", "pending"], ["danger", "error"], ["off", "offline"]]
        .filter(([k]) => counts[k] > 0).map(([k, key]) => t(`overviewAccounts.${key}`, { n: counts[k] })),
    ].join(" · ");
    setText(byId("overview-accounts-summary"), summary);

    const pulseEl = byId("overview-accounts-pulse");
    if (pulseEl) {
      pulseEl.setAttribute("aria-label", summary);
      const sorted = accounts.slice().sort((a, b) => PULSE_RANK[getAccountPulseTone(a)] - PULSE_RANK[getAccountPulseTone(b)]);
      pulseEl.replaceChildren(...(sorted.length > 0 ? sorted.map(a => el("i", { "data-tone": getAccountPulseTone(a) })) : [el("i", { "data-tone": "off" })]));
    }

    const rowsEl = byId("overview-accounts-rows");
    if (!rowsEl) return;
    if (accounts.length === 0) {
      return rowsEl.replaceChildren(el("div", { class: "flex-line line overview-row" }, el("span", { class: "ico sm" }, makeUiSvg("user", 14)), el("span", { class: "note", text: t("overviewAccounts.emptyHint") })));
    }
    rowsEl.replaceChildren(...accounts.map(acc => {
      const [connLabel] = getAccountConnectionMeta(acc);
      const daysText = formatRemainingDays(acc.remainingDays);
      const meta = [t("overviewAccounts.msgs", { msgs: Number(acc.dbStats?.messages || 0).toLocaleString() }), ...(daysText ? [daysText] : [])].join(" · ");
      return el("div", { class: "flex-line line overview-row" },
        el("span", { class: "ico sm" }, makeUiSvg("user", 14)),
        el("span", { class: "name cut", text: resolveAccountTitle(acc) }),
        el("span", { class: "grow" }),
        el("span", { class: "flex-line wrap note overview-row-parts" },
          el("span", { class: "num", text: meta }),
          el("span", { class: "flex-line overview-row-part" }, el("span", { class: "mk-dot", "data-tone": getAccountPulseTone(acc), "aria-hidden": "true" }), el("span", { text: connLabel }))),
      );
    }));
  }

  function buildAccountEditPanel(acc, titleText) {
    const labelId = `edit-label-${acc.id}`, rawId = `edit-raw-${acc.id}`;
    const draft = editDraft?.accountId === acc.id ? editDraft : { accountId: acc.id, label: acc.label || "", raw: "", error: "" };
    const labelInputEl = el("input", { id: labelId, class: "mk-input", type: "text", autocomplete: "off", value: draft.label, placeholder: t("acct.editLabelPlaceholder") });
    labelInputEl.value = draft.label;
    const rawTextareaEl = el("textarea", {
      id: rawId, class: "mk-textarea secret-textarea", rows: "4", autocomplete: "off",
      autocorrect: "off", autocapitalize: "none", spellcheck: "false", placeholder: t("acct.editRawPlaceholder"),
    });
    rawTextareaEl.value = draft.raw;
    return el("div", { class: "edit-panel" },
      el("strong", { text: t("acct.editTitle", { name: titleText }) }),
      el("div", { id: `edit-err-${acc.id}`, class: "mk-callout", "data-tone": "danger", role: "alert", hidden: !draft.error, text: draft.error || "" }),
      el("div", { class: "field" }, el("label", { for: labelId, class: "field-label", text: t("acct.editLabel") }), labelInputEl),
      el("div", { class: "field" }, el("label", { for: rawId, class: "field-label", text: t("acct.editRawLabel") }), rawTextareaEl),
      el("div", { class: "actions" },
        mkBtn("primary", { "data-action": "account-update-submit", "data-account-id": acc.id, disabled: busy, text: t("acct.editSave") }),
        mkBtn("ghost", { "data-action": "account-edit-cancel", text: t("common.cancel") })),
    );
  }

  function buildAccountConfirmBar(acc, titleText, confirmState) {
    const op = confirmState.action, isRemove = op === "remove";
    const bar = el("div", { class: "confirm-bar" },
      el("strong", { class: "confirm-bar-msg", text: t(isRemove ? "acct.confirmRemove" : "acct.confirmClear", { name: titleText }) }));
    if (isRemove) {
      const chk = el("input", { type: "checkbox", class: "mk-checkbox", id: `purge-${acc.id}`, checked: Boolean(confirmState.purge) });
      chk.checked = Boolean(confirmState.purge);
      bar.append(el("label", { class: "confirm-label", for: `purge-${acc.id}` }, chk, el("span", { text: t("acct.purgeLabel") })));
    }
    bar.append(el("div", { class: "confirm-bar-actions" },
      mkBtn("danger", { "data-action": "account-confirm-exec", "data-op": op, "data-account-id": acc.id, disabled: busy, text: t(isRemove ? "acct.confirmRemoveBtn" : "acct.confirmClearBtn") }),
      mkBtn("ghost", { "data-action": "account-confirm-cancel", text: t("common.cancel") })));
    return bar;
  }

  const MORE_MENU_SPEC = [
    { action: "account-edit-open", label: () => t("acct.editMenu") },
    { action: "account-op", op: "restart", label: () => getAccountActionLabel("restart") },
    { action: "account-confirm", op: "clear-auth", label: () => getAccountActionLabel("clear-auth") },
    { action: "account-confirm", op: "remove", cls: "more-item-danger", label: () => getAccountActionLabel("remove") },
  ];

  function buildAccountCard(acc) {
    const titleText = resolveAccountTitle(acc);
    const [connLabel, connTone] = getAccountConnectionMeta(acc);
    const [authLabel, authTone] = getAccountAuthMeta(acc);
    const days = typeof acc.remainingDays === "number" && Number.isFinite(acc.remainingDays) ? acc.remainingDays : null;
    const cleanNick = stripDouyinPrefix(acc.nickname);
    const subParts = [
      ...(acc.label && cleanNick && cleanNick !== stripDouyinPrefix(acc.label) ? [t("acct.nick", { v: cleanNick })] : []),
      ...(acc.uniqueId ? [t("acct.uid", { v: acc.uniqueId })] : []),
      ...(days !== null ? [t("acct.session", { v: formatRemainingDays(days) })] : []),
    ];

    const isEnabled = acc.enabled !== false;
    const actionNodes = [
      ...(acc.channelId ? [mkBtn("secondary", { "data-action": "open-channel", "data-channel-id": acc.channelId }, el("mk-icon", { name: "external-link", size: "13" }), el("span", { text: t("acct.openChat") }))] : []),
      mkBtn("secondary", { "data-action": "account-op", "data-op": "sync", "data-account-id": acc.id, disabled: busy || !isAccountSyncReady(acc), text: getAccountActionLabel("sync") }),
      mkBtn("secondary", { "data-action": "account-op", "data-op": isEnabled ? "stop" : "start", "data-account-id": acc.id, disabled: busy, text: getAccountActionLabel(isEnabled ? "stop" : "start") }),
      el("details", { class: "more-menu", "data-more-menu": acc.id },
        el("summary", { class: "mk-btn more-trigger", "data-variant": "ghost", "data-size": "sm", "aria-label": t("acct.moreAria", { name: titleText }) }, el("mk-icon", { name: "ellipsis", size: "14" })),
        el("div", { class: "more-popover", role: "menu" },
          ...MORE_MENU_SPEC.map(item => el("button", {
            type: "button", class: item.cls ? `more-item ${item.cls}` : "more-item", role: "menuitem",
            "data-action": item.action, ...(item.op ? { "data-op": item.op } : {}), "data-account-id": acc.id, text: item.label(),
          })))),
    ];

    const dbStats = acc.dbStats || {};
    const card = el("article", { class: "mk-card mk-stack" },
      el("div", { class: "mk-row" },
        el("span", { class: "ico", "aria-hidden": "true" }, makeUiSvg("user", 16)),
        el("div", { class: "grow" },
          el("div", { class: "title" },
            el("h3", { text: titleText }),
            el("span", { class: "mk-badge", "data-tone": connTone }, el("span", { class: "mk-dot", "data-tone": connTone, "aria-hidden": "true" }), el("span", { text: connLabel })),
            el("span", { class: "mk-badge", "data-tone": authTone, text: authLabel })),
          el("p", { text: subParts.join(" · ") })),
        el("div", { class: "actions" }, ...actionNodes)),
      el("div", { class: "account-metrics" },
        el("span", { text: t("acct.metricConvs", { n: Number(dbStats.conversations || 0).toLocaleString() }) }),
        el("span", { text: t("acct.metricMsgs", { n: Number(dbStats.messages || 0).toLocaleString() }) }),
        el("span", { text: t("acct.metricMedia", { v: formatBytes(dbStats.mediaCacheBytes) }) }),
        ...(acc.lastSyncAt ? [el("span", { text: t("acct.metricSync", { v: formatTimestamp(acc.lastSyncAt) }) })] : [])),
    );

    if (authTone === "danger") card.append(el("div", { class: "mk-callout", "data-tone": "danger", text: t("acct.expiredWarn") }));
    else if (days !== null && days > 0 && days < 7) card.append(el("div", { class: "mk-callout", "data-tone": "warning", text: t("acct.expiringWarn", { v: formatRemainingDays(days).replace("剩余 ", "") }) }));
    if (acc.lastError) {
      card.append(el("div", { class: "mk-callout mk-stack", "data-tone": "warning" },
        el("span", { text: t("acct.syncErrHint") }),
        el("details", { class: "tech-details" }, el("summary", { text: t("common.details") }), el("div", { class: "details-body" }, el("pre", { class: "mk-code diag", tabindex: "0", text: acc.lastError })))));
    }
    if (editingAccountId === acc.id) card.append(buildAccountEditPanel(acc, titleText));
    if (pendingAccountConfirm?.id === acc.id) card.append(buildAccountConfirmBar(acc, titleText, pendingAccountConfirm));
    return card;
  }

  function renderAccountsList() {
    const list = byId("accounts-list");
    const hasAuthoritative = status?.ok !== false && Array.isArray(status?.accounts);
    const accounts = getKnownAccounts();

    if (hasAuthoritative) {
      const idSet = new Set(accounts.map(a => a.id));
      reconcileCleanConfirmTarget(idSet);
      if (editingAccountId && !idSet.has(editingAccountId)) { editingAccountId = null; editDraft = null; }
      if (pendingAccountConfirm && !idSet.has(pendingAccountConfirm.id)) pendingAccountConfirm = null;

      const cleanSelect = byId("clean-account");
      if (cleanSelect) {
        const preserved = selectedCleanAccount || cleanSelect.value;
        cleanSelect.replaceChildren(el("option", { value: "", text: t("storage.allAccounts") }), ...accounts.map(acc => el("option", { value: acc.id, text: resolveAccountTitle(acc) })));
        if (preserved && idSet.has(preserved)) cleanSelect.value = preserved;
        else { cleanSelect.value = ""; selectedCleanAccount = ""; }
      }
    }

    const activeEl = document.activeElement;
    const focusState = activeEl && list.contains(activeEl) && activeEl.id
      ? { id: activeEl.id, start: typeof activeEl.selectionStart === "number" ? activeEl.selectionStart : null, end: typeof activeEl.selectionEnd === "number" ? activeEl.selectionEnd : null }
      : null;

    if (accounts.length === 0) {
      return list.replaceChildren(el("div", { class: "mk-empty" }, el("mk-icon", { name: "users", size: "24" }), el("strong", { text: t("acct.emptyTitle") }), el("p", { class: "note", text: t("acct.emptyDesc") })));
    }
    list.replaceChildren(...accounts.map(buildAccountCard));
    if (focusState) {
      const nextFocus = byId(focusState.id);
      if (nextFocus && typeof nextFocus.focus === "function") {
        nextFocus.focus();
        if (focusState.start !== null && focusState.end !== null && typeof nextFocus.setSelectionRange === "function") {
          try { nextFocus.setSelectionRange(focusState.start, focusState.end); } catch {}
        }
      }
    }
  }

  function renderStorageStats() {
    renderOverviewStorageCard();
    if (!storageData) return;

    const dbBytes = Number(storageData.dbBytes || 0), mediaBytes = Number(storageData.mediaCacheBytes || 0);
    const totalBytes = typeof storageData.totalBytes === "number" ? storageData.totalBytes : dbBytes + mediaBytes;
    setText(byId("storage-total"), formatBytes(totalBytes));
    setText(byId("storage-db"), formatBytes(dbBytes));
    setText(byId("storage-media"), formatBytes(mediaBytes));
    renderStorageBar(byId("storage-bar"), dbBytes, mediaBytes);

    const container = byId("storage-accounts-list");
    const items = Array.isArray(storageData.accounts) ? storageData.accounts : [];
    if (Array.isArray(storageData.accounts)) reconcileCleanConfirmTarget(new Set(items.map(i => i.accountId || i.accountID).filter(Boolean)));
    if (items.length === 0) return container.replaceChildren(el("p", { class: "note", text: t("storage.noAccounts") }));

    const accountsById = new Map(getKnownAccounts().map(a => [a.id, a]));
    container.replaceChildren(...items.map(item => {
      const id = item.accountId || item.accountID || "", acc = accountsById.get(id);
      const name = stripDouyinPrefix(item.displayName) || (acc ? resolveAccountTitle(acc) : id);
      const files = typeof item.mediaFileCount === "number" ? t("storage.filesCount", { n: item.mediaFileCount }) : "";
      const usageText = `${t("overviewStorage.breakdown", { db: formatBytes(item.dbBytes), media: formatBytes(item.mediaCacheBytes) })}${files}`;
      return el("div", { class: "list-item" }, el("div", { class: "list-item-head" }, el("span", { class: "list-item-title", text: name }), el("span", { class: "list-item-meta num", text: usageText })));
    }));
  }

  function renderAll() {
    if (!status) {
      showView("boot-view");
      byId("boot-loading").hidden = Boolean(bootError);
      byId("boot-error").hidden = !bootError;
      if (bootError) {
        setText(byId("boot-reason"), bootError.message || t("boot.reasonFallback"));
        setText(byId("boot-diagnostic"), JSON.stringify({ code: bootError.code, message: bootError.message, hint: bootError.hint, exitCode: bootError.exitCode }, null, 2));
      }
      return syncHostHeader();
    }
    if (status.installed === false) { showView("onboarding-view"); renderOnboarding(); return syncHostHeader(); }

    showView("workspace-view");
    syncLayoutMode(false);
    renderDaemonSection();
    renderOverviewAccountsCard();
    renderAccountsList();
    renderStorageStats();
    syncHostHeader();
    if (activeTab === "storage" && !storageData && !storageLoading && !storageFailed) void loadStorageStats({ silent: true });
  }

  /* ---------------- Data Loaders & Polling ---------------- */

  async function refreshStatus() {
    if (reading) { pendingRefresh = true; return; }
    reading = true;
    try {
      const next = await window.morning.call("status", {});
      if (next?.ok !== false && Array.isArray(next?.accounts)) lastKnownAccounts = next.accounts;
      status = next;
      bootError = null;
      renderAll();
    } catch (err) {
      if (!status) { bootError = err; renderAll(); }
      else notify(err?.message || t("common.refreshFailed"), "warning");
    } finally {
      reading = false;
      syncPolling();
      if (pendingRefresh) { pendingRefresh = false; void refreshStatus(); }
    }
  }

  async function loadStorageStats({ silent = false } = {}) {
    const seq = ++storageReqSeq;
    storageLoading = true;
    storageFailed = false;
    try {
      const res = await call("storage-stats", {});
      if (seq !== storageReqSeq) return;
      storageData = res;
      storageFailed = false;
      storageLoading = false;
      renderStorageStats();
    } catch (err) {
      if (seq !== storageReqSeq) return;
      storageFailed = true;
      storageLoading = false;
      renderStorageStats();
      if (!silent) notify(err?.message || t("storage.loadFailed"), "warning");
    } finally {
      if (seq === storageReqSeq) storageLoading = false;
    }
  }

  const isViewVisible = () => !document.hidden && hostVisible;
  const hasTransitionalState = () =>
    status?.service?.phase === "starting" || status?.service?.phase === "restarting" ||
    getKnownAccounts().some(a => a.enabled !== false && a.running && !a.online);

  function stopPolling() { if (pollTimer) clearInterval(pollTimer); pollTimer = null; pollIntervalMs = 0; }

  function syncPolling() {
    if (!isViewVisible() || !status?.installed) return stopPolling();
    const nextMs = hasTransitionalState() ? TRANSITIONAL_POLL_MS : IDLE_POLL_MS;
    if (pollTimer && pollIntervalMs === nextMs) return;
    stopPolling();
    pollIntervalMs = nextMs;
    pollTimer = setInterval(() => { if (!busy && !reading && isViewVisible()) void refreshStatus(); }, nextMs);
  }

  function handleVisibilityChange(nextHostVisible) {
    const wasVisible = effectiveVisible;
    if (typeof nextHostVisible === "boolean") hostVisible = nextHostVisible;
    effectiveVisible = isViewVisible();
    if (!effectiveVisible) return stopPolling();
    syncPolling();
    if (!wasVisible) void refreshStatus();
  }

  function cleanupAll() { stopPolling(); clearTimeout(noticeTimer); noticeTimer = null; }

  /* ---------------- Declarative Action Dispatch ---------------- */

  const IMMEDIATE_ACTIONS = {
    "open-sidebar": () => setSplitSidebarOpen(true),
    "dismiss-copy": () => { byId("manual-copy").hidden = true; byId("selected-text").value = ""; },
    "boot-details": target => { const p = byId("boot-details-panel"); p.hidden = !p.hidden; target?.setAttribute("aria-expanded", String(!p.hidden)); },
    "daemon-details": target => {
      const p = byId("daemon-details-panel");
      if (!p) return;
      p.hidden = !p.hidden;
      target?.setAttribute("aria-expanded", String(!p.hidden));
      if (target) setText(target, t(p.hidden ? "common.details" : "common.collapse"));
    },
    "copy-boot": () => copyText(byId("boot-diagnostic").textContent, t("common.copiedDiag")),
    "copy-install-cmd": () => copyText(byId("install-cmd-pre").textContent, t("common.copiedCmd")),
    "copy-daemon-failure": () => copyText(status?.service?.failure || "", t("common.copiedFailure")),
    "toggle-add-wizard": () => setAddOpen(!addOpen),
    "close-add-wizard": () => setAddOpen(false),
    "clear-add-input": () => {
      const raw = byId("add-raw-input");
      if (raw) { raw.value = ""; raw.removeAttribute("aria-invalid"); raw.focus(); }
      setPanelError("add-account-error", "");
    },
    "open-channel": async target => {
      const chId = target.dataset.channelId;
      if (chId && typeof window.morning?.ui?.openPage === "function") await window.morning.ui.openPage(`channel:${chId}`);
    },
    "account-edit-open": target => {
      pendingAccountConfirm = null;
      const accountId = target.dataset.accountId, acc = getKnownAccounts().find(a => a.id === accountId);
      editingAccountId = accountId;
      editDraft = { accountId, label: acc?.label || "", raw: "", error: "" };
      renderAccountsList();
      byId(`edit-label-${editingAccountId}`)?.focus();
    },
    "account-edit-cancel": () => { editingAccountId = null; editDraft = null; renderAccountsList(); },
    "account-confirm": target => {
      editingAccountId = null; editDraft = null;
      pendingAccountConfirm = { id: target.dataset.accountId, action: target.dataset.op, purge: false };
      renderAccountsList();
    },
    "account-confirm-cancel": () => { pendingAccountConfirm = null; renderAccountsList(); },
    "storage-clean-prompt": () => {
      setPanelError("storage-error", "");
      const accountId = byId("clean-account")?.value || "";
      if (accountId && !getKnownAccounts().some(a => a.id === accountId)) {
        dismissCleanConfirm();
        return setPanelError("storage-error", t("storage.selectMissing"));
      }
      const label = accountId ? resolveAccountLabelById(accountId) : t("storage.allAccounts");
      cleanConfirmTarget = { all: !accountId, accountId, label };
      setText(byId("storage-clean-confirm-text"), cleanConfirmTarget.all ? t("storage.confirmAll") : t("storage.confirmOne", { label }));
      byId("storage-clean-confirm").hidden = false;
    },
    "storage-clean-cancel": dismissCleanConfirm,
  };

  async function runDaemonOp(op) {
    await call("daemon-control", { action: op });
    notify(t(op === "start" ? "daemon.started" : op === "stop" ? "daemon.stopped" : "daemon.restarting"), "success");
    await refreshStatus();
  }

  const BUSY_ACTIONS = {
    "boot-retry": refreshStatus,
    "recheck-install": refreshStatus,
    "refresh-status": refreshStatus,
    "daemon-start": () => runDaemonOp("start"),
    "daemon-stop": () => runDaemonOp("stop"),
    "daemon-restart": () => runDaemonOp("restart"),

    "engine-install": async () => {
      notify(t("engine.installing"), "neutral");
      const res = await call("engine-install", {});
      notify(t("engine.installed", { ver: formatVer(res.version) }), "success");
      await refreshStatus();
    },

    "engine-update-check": async () => {
      const res = await call("engine-update", { action: "check" });
      engineUpdateInfo = res;
      renderDaemonSection();
      notify(
        res.updateAvailable
          ? t("engine.newVersionFound", { ver: formatVer(res.latestVersion) })
          : t("engine.alreadyLatest", { ver: formatVer(res.currentVersion || status?.version || "") }),
        res.updateAvailable ? "neutral" : "success",
      );
    },

    "engine-update-apply": async () => {
      notify(t("engine.updating"), "neutral");
      const res = await call("engine-update", { action: "apply" });
      engineUpdateInfo = null;
      if (res.restartError) notify(res.restartError, "warning");
      else if (res.updated) notify(t(res.restarted ? "engine.updatedRestarted" : "engine.updated", { ver: formatVer(res.version) }), "success");
      else notify(t("engine.alreadyLatest", { ver: formatVer(res.version) }), "success");
      await refreshStatus();
    },

    "account-add": async () => {
      setPanelError("add-account-error", "");
      const rawInput = byId("add-raw-input"), labelInput = byId("add-label-input");
      const raw = rawInput.value.trim(), label = labelInput.value.trim();
      if (!raw) { rawInput.setAttribute("aria-invalid", "true"); setPanelError("add-account-error", t("add.rawRequired")); return rawInput.focus(); }
      rawInput.removeAttribute("aria-invalid");
      const res = await call("account-add", { raw, ...(label ? { label } : {}) });
      rawInput.value = ""; labelInput.value = "";
      setAddOpen(false);
      const name = resolveAccountTitle(res.account);
      if (res.autoStartError) notify(t("acct.addedAutoStartErr", { name, err: res.autoStartError }), "warning");
      else if (res.autoStarted) notify(t("acct.addedAutoStarted", { name }), "success");
      else notify(t(res.created === false ? "acct.loginUpdated" : "acct.added", { name }), "success");
      await refreshStatus();
    },

    "account-update-submit": async target => {
      const accountId = target.dataset.accountId;
      const labelInput = byId(`edit-label-${accountId}`), rawInput = byId(`edit-raw-${accountId}`), errBox = byId(`edit-err-${accountId}`);
      if (errBox) { errBox.hidden = true; errBox.textContent = ""; }
      const label = (labelInput ? labelInput.value : editDraft?.accountId === accountId ? editDraft.label : "").trim();
      const raw = (rawInput ? rawInput.value : editDraft?.accountId === accountId ? editDraft.raw : "").trim();
      try {
        const res = await call("account-update", { accountId, label, ...(raw ? { raw } : {}) });
        if (rawInput) rawInput.value = "";
        editingAccountId = null; editDraft = null;
        notify(t("acct.updated", { name: resolveAccountTitle(res.account) || resolveAccountLabelById(accountId) }), "success");
        await refreshStatus();
      } catch (err) {
        const errMsg = err?.message || t("acct.updateFailed");
        if (editDraft?.accountId === accountId) editDraft.error = errMsg;
        if (errBox) { errBox.textContent = errMsg; errBox.hidden = false; }
        else notify(errMsg, "warning");
      }
    },

    "account-op": async target => {
      const { accountId, op } = target.dataset;
      const res = await call("account-control", { accountId, action: op });
      if (op === "sync" && Array.isArray(res?.results)) {
        const entry = res.results.find(item => item && item.accountId === accountId) || res.results[0];
        if (!entry || entry.ok !== true) throw new Error(entry?.error || t("acct.syncFailed"));
      }
      notify(t("acct.opDone", { name: resolveAccountLabelById(accountId), op: getAccountActionLabel(op) }), "success");
      await refreshStatus();
    },

    "account-confirm-exec": async target => {
      const { accountId, op } = target.dataset;
      const payload = { accountId, action: op };
      if (op === "remove") {
        const chk = byId(`purge-${accountId}`);
        payload.purge = Boolean(chk ? chk.checked : pendingAccountConfirm?.purge);
      }
      await call("account-control", payload);
      pendingAccountConfirm = null;
      notify(t("acct.opDone", { name: resolveAccountLabelById(accountId), op: getAccountActionLabel(op) }), "success");
      await Promise.all([refreshStatus(), loadStorageStats({ silent: true })]);
    },

    "storage-refresh": async () => { setPanelError("storage-error", ""); await loadStorageStats(); },

    "storage-clean-exec": async () => {
      setPanelError("storage-error", "");
      const targetSnapshot = cleanConfirmTarget;
      dismissCleanConfirm();
      if (!targetSnapshot) return;
      if (!targetSnapshot.all && !getKnownAccounts().some(a => a.id === targetSnapshot.accountId)) {
        const msg = t("storage.cleanCancelled", { label: targetSnapshot.label });
        setPanelError("storage-error", msg);
        return notify(msg, "warning");
      }
      const res = await call("storage-clean", targetSnapshot.all ? { target: "media" } : { target: "media", accountId: targetSnapshot.accountId });
      const freed = typeof res.bytesFreed === "number" ? res.bytesFreed : typeof res.freedBytes === "number" ? res.freedBytes : 0;
      const files = typeof res.filesRemoved === "number" ? res.filesRemoved : typeof res.removedFiles === "number" ? res.removedFiles : 0;
      notify(t("storage.cleanDone", { files, bytes: formatBytes(freed) }), "success");
      await Promise.all([loadStorageStats({ silent: true }), refreshStatus()]);
    },
  };

  async function handleAction(action, target) {
    if (IMMEDIATE_ACTIONS[action]) return IMMEDIATE_ACTIONS[action](target);
    const handler = BUSY_ACTIONS[action];
    if (!handler || busy) return;

    busy = true;
    if (target) target.disabled = true;
    try {
      await handler(target);
    } catch (err) {
      const msg = err?.message || t("common.opFailed");
      if (action === "account-add" && addOpen) setPanelError("add-account-error", msg);
      else if (action === "storage-clean-exec" || action === "storage-refresh") { setPanelError("storage-error", msg); notify(msg, "warning"); }
      else notify(msg, action === "account-op" && target?.dataset?.op === "sync" ? "danger" : "warning");
    } finally {
      busy = false;
      if (target) target.disabled = false;
      if (status?.installed) { renderDaemonSection(); syncAccountActionDisabledState(); }
    }
  }

  /* ---------------- Mount & Event Wiring ---------------- */

  document.addEventListener("click", event => {
    const clickedMore = event.target.closest("details[data-more-menu]");
    for (const menu of document.querySelectorAll("details[data-more-menu]")) if (menu !== clickedMore) menu.removeAttribute("open");
    const navBtn = event.target.closest("button[data-nav]");
    if (navBtn) return selectTab(navBtn.dataset.nav);
    const actionBtn = event.target.closest("button[data-action]");
    if (actionBtn) { if (clickedMore) clickedMore.removeAttribute("open"); void handleAction(actionBtn.dataset.action, actionBtn); }
  });

  byId("add-raw-input")?.addEventListener("input", () => {
    const input = byId("add-raw-input");
    if (input?.getAttribute("aria-invalid") === "true") { input.removeAttribute("aria-invalid"); setPanelError("add-account-error", ""); }
  });

  byId("accounts-list")?.addEventListener("input", event => {
    const tEl = event.target;
    if (!tEl || !editingAccountId || editDraft?.accountId !== editingAccountId) return;
    if (tEl.id === `edit-label-${editingAccountId}`) editDraft.label = tEl.value;
    else if (tEl.id === `edit-raw-${editingAccountId}`) editDraft.raw = tEl.value;
  });

  byId("accounts-list")?.addEventListener("change", event => {
    const tEl = event.target;
    if (tEl && pendingAccountConfirm?.action === "remove" && tEl.id === `purge-${pendingAccountConfirm.id}`) pendingAccountConfirm.purge = Boolean(tEl.checked);
  });

  byId("clean-account")?.addEventListener("change", event => {
    selectedCleanAccount = event.target.value;
    if (cleanConfirmTarget) dismissCleanConfirm();
    setPanelError("storage-error", "");
  });

  const workspacePane = byId("workspace-view");
  workspacePane?.addEventListener("mk-sidebar-change", event => {
    if (typeof event?.detail?.docked === "boolean") { isDocked = event.detail.docked; byId("narrow-topbar").hidden = isDocked; }
  });

  try { window.matchMedia?.(`(min-width: ${DOCK_BREAKPOINT}px)`)?.addEventListener?.("change", () => syncLayoutMode(false)); } catch {}
  try { if (typeof ResizeObserver === "function" && workspacePane) new ResizeObserver(() => syncLayoutMode(false)).observe(workspacePane); } catch {}
  window.addEventListener("resize", () => syncLayoutMode(false));

  window.morning?.onContext?.(ctx => { if (ctx && typeof ctx === "object" && "locale" in ctx) applyLocale(ctx.locale); });
  window.morning?.onVisibility?.(state => handleVisibilityChange(state !== "hidden"));
  window.morning?.onEvent?.(event => { if (event && REFRESH_EVENTS.has(event.type) && isViewVisible()) void refreshStatus(); });
  document.addEventListener("visibilitychange", () => handleVisibilityChange());
  window.addEventListener("pagehide", cleanupAll);
  window.addEventListener("beforeunload", cleanupAll);

  applyStaticTranslations();
  syncLayoutMode(true);
  selectTab("overview");
  void refreshStatus();
})();
