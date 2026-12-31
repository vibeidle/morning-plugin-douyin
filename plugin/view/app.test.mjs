import assert from "node:assert/strict";
import fs from "node:fs";
import { createRequire } from "node:module";
import path from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";

const requireCJS = createRequire(import.meta.url);
const __dirname = path.dirname(fileURLToPath(import.meta.url));
const appScriptPath = path.join(__dirname, "app.js");

const DOUYIN_ICON_PATH =
  "M19.59 6.69a4.83 4.83 0 0 1-3.77-4.25V2h-3.45v13.67a2.89 2.89 0 0 1-2.88 2.5 2.89 2.89 0 0 1-2.89-2.89 2.89 2.89 0 0 1 2.89-2.89c.28 0 .54.04.79.1V9.01a6.27 6.27 0 0 0-.79-.05 6.34 6.34 0 0 0-6.34 6.34 6.34 6.34 0 0 0 6.34 6.34 6.34 6.34 0 0 0 6.33-6.34V8.69a8.18 8.18 0 0 0 4.78 1.52V6.76a4.85 4.85 0 0 1-1.01-.07Z";

const FROZEN_MORNING_TOKENS = new Set([
  "background",
  "foreground",
  "muted",
  "muted-foreground",
  "faint",
  "card",
  "card-foreground",
  "popover",
  "popover-foreground",
  "border",
  "border-subtle",
  "input",
  "ring",
  "hover",
  "active",
  "selected",
  "primary",
  "primary-foreground",
  "primary-soft",
  "destructive",
  "destructive-foreground",
  "destructive-soft",
  "success",
  "success-soft",
  "warning",
  "warning-soft",
  "scrim",
  "mark",
  "shadow-popover",
  "shadow-dialog",
  "radius-control",
  "radius-card",
  "radius-dialog",
]);

function readViewFile(name) {
  return fs.readFileSync(path.join(__dirname, name), "utf8");
}

/* ---------------- Lightweight Zero-Dependency DOM Harness ---------------- */

function createMiniDOM(htmlSource) {
  let activeElement = null;

  class MiniElement {
    constructor(tagName) {
      this.tagName = String(tagName || "div").toUpperCase();
      this.parentNode = null;
      this.children = [];
      this.attrs = new Map();
      this.listeners = new Map();
      this.style = {};
      this.hidden = false;
      this.disabled = false;
      this.checked = false;
      this.selectionStart = null;
      this.selectionEnd = null;
      this._value = "";
      this._textContent = "";
      this._classes = new Set();
      this.classList = {
        add: (...cls) => cls.forEach(c => this._classes.add(c)),
        remove: (...cls) => cls.forEach(c => this._classes.delete(c)),
        toggle: (c, force) => {
          const on = force === undefined ? !this._classes.has(c) : Boolean(force);
          if (on) this._classes.add(c);
          else this._classes.delete(c);
          return on;
        },
        contains: c => this._classes.has(c),
      };
      this.dataset = new Proxy(
        {},
        {
          get: (_, prop) => {
            if (typeof prop !== "string") return undefined;
            const attrName = "data-" + prop.replace(/[A-Z]/g, m => `-${m.toLowerCase()}`);
            return this.attrs.get(attrName);
          },
          set: (_, prop, val) => {
            if (typeof prop !== "string") return true;
            const attrName = "data-" + prop.replace(/[A-Z]/g, m => `-${m.toLowerCase()}`);
            this.attrs.set(attrName, String(val));
            return true;
          },
          deleteProperty: (_, prop) => {
            if (typeof prop !== "string") return true;
            const attrName = "data-" + prop.replace(/[A-Z]/g, m => `-${m.toLowerCase()}`);
            this.attrs.delete(attrName);
            return true;
          },
        },
      );
      if (this.tagName === "TEMPLATE") {
        this.content = new MiniElement("#fragment");
      }
    }

    get id() {
      return this.attrs.get("id") || "";
    }
    set id(v) {
      this.attrs.set("id", String(v));
    }
    get className() {
      return Array.from(this._classes).join(" ");
    }
    set className(v) {
      this._classes = new Set(String(v || "").split(/\s+/).filter(Boolean));
    }
    get value() {
      if (this.tagName === "SELECT") {
        const opts = this.children.filter(c => c.tagName === "OPTION");
        if (opts.length > 0 && !opts.some(o => o._value === this._value)) {
          return opts[0]._value;
        }
      }
      return this._value;
    }
    set value(v) {
      this._value = String(v ?? "");
    }
    get textContent() {
      if (this.children.length === 0) return this._textContent;
      return this.children.map(c => c.textContent).join("");
    }
    set textContent(v) {
      this.children = [];
      this._textContent = String(v ?? "");
    }

    setAttribute(name, val) {
      const lower = String(name).toLowerCase();
      this.attrs.set(lower, String(val));
      if (lower === "class") this.className = val;
      if (lower === "hidden") this.hidden = true;
      if (lower === "disabled") this.disabled = true;
      if (lower === "checked") this.checked = true;
      if (lower === "value") this._value = String(val);
    }
    getAttribute(name) {
      const lower = String(name).toLowerCase();
      return this.attrs.has(lower) ? this.attrs.get(lower) : null;
    }
    removeAttribute(name) {
      const lower = String(name).toLowerCase();
      this.attrs.delete(lower);
      if (lower === "hidden") this.hidden = false;
      if (lower === "disabled") this.disabled = false;
      if (lower === "checked") this.checked = false;
    }
    hasAttribute(name) {
      return this.attrs.has(String(name).toLowerCase());
    }
    append(...nodes) {
      for (const n of nodes) {
        if (n == null || n === false) continue;
        if (typeof n === "string") {
          const textNode = new MiniElement("#text");
          textNode._textContent = n;
          textNode.parentNode = this;
          this.children.push(textNode);
        } else if (n.tagName === "#FRAGMENT") {
          for (const child of n.children) {
            const copy = child.cloneNode(true);
            copy.parentNode = this;
            this.children.push(copy);
          }
        } else {
          n.parentNode = this;
          this.children.push(n);
        }
      }
    }
    prepend(...nodes) {
      const existing = this.children.slice();
      this.children = [];
      this.append(...nodes);
      for (const child of existing) {
        child.parentNode = this;
        this.children.push(child);
      }
    }
    replaceChildren(...nodes) {
      if (activeElement && this.contains(activeElement) && activeElement !== this) {
        activeElement = null;
      }
      for (const c of this.children) c.parentNode = null;
      this.children = [];
      this._textContent = "";
      this.append(...nodes);
    }
    cloneNode(deep = false) {
      const copy = new MiniElement(this.tagName);
      copy._textContent = this._textContent;
      copy._value = this._value;
      copy.hidden = this.hidden;
      copy.disabled = this.disabled;
      copy.checked = this.checked;
      copy._classes = new Set(this._classes);
      for (const [k, v] of this.attrs.entries()) copy.attrs.set(k, v);
      if (deep) {
        for (const c of this.children) {
          const cc = c.cloneNode(true);
          cc.parentNode = copy;
          copy.children.push(cc);
        }
      }
      return copy;
    }
    contains(node) {
      let cur = node;
      while (cur) {
        if (cur === this) return true;
        cur = cur.parentNode;
      }
      return false;
    }
    matches(selector) {
      const sel = selector.trim();
      const m = sel.match(/^([a-z0-9_-]*)(?:\.([a-z0-9_-]+))?(?:\[([^\]]+)\])?$/i);
      if (!m) return false;
      const [, tag, cls, attrExpr] = m;
      if (tag && this.tagName !== tag.toUpperCase()) return false;
      if (cls && !this._classes.has(cls)) return false;
      if (attrExpr) {
        const eq = attrExpr.indexOf("=");
        if (eq === -1) {
          if (!this.attrs.has(attrExpr.toLowerCase())) return false;
        } else {
          const k = attrExpr.slice(0, eq).trim().toLowerCase();
          const v = attrExpr.slice(eq + 1).trim().replace(/^["']|["']$/g, "");
          if (this.attrs.get(k) !== v) return false;
        }
      }
      return true;
    }
    closest(selector) {
      let cur = this;
      while (cur && cur.tagName !== "#DOCUMENT") {
        if (cur.matches(selector)) return cur;
        cur = cur.parentNode;
      }
      return null;
    }
    querySelectorAll(selector) {
      const out = [];
      const walk = node => {
        for (const child of node.children) {
          if (child.matches(selector)) out.push(child);
          walk(child);
        }
      };
      walk(this);
      return out;
    }
    querySelector(selector) {
      return this.querySelectorAll(selector)[0] || null;
    }
    addEventListener(type, fn) {
      if (!this.listeners.has(type)) this.listeners.set(type, []);
      this.listeners.get(type).push(fn);
    }
    dispatchEvent(event) {
      const ev = { target: this, bubbles: true, ...event };
      let cur = this;
      while (cur) {
        const list = cur.listeners.get(ev.type) || [];
        for (const fn of list) fn(ev);
        if (!ev.bubbles) break;
        cur = cur.parentNode;
      }
    }
    focus() {
      activeElement = this;
    }
    select() {}
    setSelectionRange(start, end) {
      this.selectionStart = start;
      this.selectionEnd = end;
    }
    getBoundingClientRect() {
      return { width: 1200, height: 800 };
    }
  }

  const docRoot = new MiniElement("#document");
  const documentElement = new MiniElement("html");
  const body = new MiniElement("body");
  docRoot.append(documentElement);
  documentElement.append(body);

  const stack = [body];
  const voidTags = new Set(["meta", "link", "input", "hr", "br", "img"]);
  const tagRegex = /<!--[\s\S]*?-->|<\/([a-z0-9-]+)\s*>|<([a-z0-9-]+)((?:\s+[^<>]*?)?)(\/?)>/gi;
  let lastIndex = 0;
  let match;
  while ((match = tagRegex.exec(htmlSource)) !== null) {
    if (match.index > lastIndex) {
      const text = htmlSource.slice(lastIndex, match.index);
      if (text.trim()) {
        const parent = stack[stack.length - 1];
        if (parent.tagName === "TEMPLATE") parent.content.append(text);
        else parent.append(text);
      }
    }
    lastIndex = tagRegex.lastIndex;
    if (match[0].startsWith("<!--")) continue;
    if (match[1]) {
      const closing = match[1].toUpperCase();
      while (stack.length > 1 && stack[stack.length - 1].tagName !== closing) {
        stack.pop();
      }
      if (stack.length > 1) stack.pop();
      continue;
    }
    const tag = match[2].toLowerCase();
    if (tag === "html" || tag === "head" || tag === "body" || tag === "title" || tag === "script") {
      continue;
    }
    const rawAttrs = match[3] || "";
    const selfClose = match[4] === "/" || voidTags.has(tag);
    const el = new MiniElement(tag);
    const attrRegex = /([a-zA-Z0-9_:-]+)(?:\s*=\s*(?:"([^"]*)"|'([^']*)'))?/g;
    let am;
    while ((am = attrRegex.exec(rawAttrs)) !== null) {
      const k = am[1];
      const v = am[2] ?? am[3] ?? "";
      el.setAttribute(k, v);
    }
    const parent = stack[stack.length - 1];
    if (parent.tagName === "TEMPLATE") parent.content.append(el);
    else parent.append(el);
    if (!selfClose) stack.push(el);
  }

  const findById = (node, id) => {
    for (const child of node.children) {
      if (child.id === id) return child;
      const found = findById(child, id);
      if (found) return found;
    }
    return null;
  };

  const document = {
    hidden: false,
    documentElement,
    body,
    get activeElement() {
      return activeElement;
    },
    getElementById: id => findById(docRoot, id),
    createElement: tag => new MiniElement(tag),
    createElementNS: (_ns, tag) => new MiniElement(tag),
    querySelectorAll: sel => docRoot.querySelectorAll(sel),
    querySelector: sel => docRoot.querySelector(sel),
    addEventListener: (type, fn) => docRoot.addEventListener(type, fn),
  };

  return { document, docRoot };
}

function mountPluginUI({ callHandler, locale = "zh-Hans" }) {
  const html = readViewFile("index.html");
  const { document } = createMiniDOM(html);

  const intervals = new Map();
  let nextTimerId = 1;
  const calls = [];
  const contextListeners = [];
  const headerUpdates = [];
  const windowListeners = new Map();

  const mockWindow = {
    document,
    navigator: { language: locale },
    addEventListener(type, fn) {
      if (!windowListeners.has(type)) windowListeners.set(type, []);
      windowListeners.get(type).push(fn);
    },
    matchMedia: () => ({ matches: true, addEventListener() {} }),
    innerWidth: 1200,
    morning: {
      visibility: "visible",
      context: { locale },
      call: async (name, input) => {
        calls.push({ name, input });
        return callHandler(name, input);
      },
      ui: {
        setHeader: async spec => {
          headerUpdates.push(spec);
        },
        openPage: async () => {},
        copyText: async () => {},
      },
      onContext(fn) {
        contextListeners.push(fn);
      },
      onVisibility() {},
      onEvent() {},
    },
  };

  const prevGlobals = {
    window: globalThis.window,
    document: globalThis.document,
    morning: globalThis.morning,
    setInterval: globalThis.setInterval,
    clearInterval: globalThis.clearInterval,
    setTimeout: globalThis.setTimeout,
    clearTimeout: globalThis.clearTimeout,
  };
  const origNavDesc = Object.getOwnPropertyDescriptor(globalThis, "navigator");

  globalThis.window = mockWindow;
  globalThis.document = document;
  globalThis.morning = mockWindow.morning;
  Object.defineProperty(globalThis, "navigator", {
    value: mockWindow.navigator,
    configurable: true,
    writable: true,
  });
  globalThis.setInterval = (fn, ms) => {
    const id = nextTimerId++;
    intervals.set(id, { fn, ms });
    return id;
  };
  globalThis.clearInterval = id => {
    intervals.delete(id);
  };
  globalThis.setTimeout = () => nextTimerId++;
  globalThis.clearTimeout = () => {};

  delete requireCJS.cache[appScriptPath];
  requireCJS(appScriptPath);

  const flush = async () => {
    for (let i = 0; i < 10; i++) await Promise.resolve();
  };

  const cleanup = () => {
    for (const fn of windowListeners.get("pagehide") || []) fn();
    intervals.clear();
    if (prevGlobals.window === undefined) delete globalThis.window;
    else globalThis.window = prevGlobals.window;
    if (prevGlobals.document === undefined) delete globalThis.document;
    else globalThis.document = prevGlobals.document;
    if (prevGlobals.morning === undefined) delete globalThis.morning;
    else globalThis.morning = prevGlobals.morning;
    if (origNavDesc) Object.defineProperty(globalThis, "navigator", origNavDesc);
    globalThis.setInterval = prevGlobals.setInterval;
    globalThis.clearInterval = prevGlobals.clearInterval;
    globalThis.setTimeout = prevGlobals.setTimeout;
    globalThis.clearTimeout = prevGlobals.clearTimeout;
  };

  return {
    document,
    calls,
    intervals,
    headerUpdates,
    cleanup,
    emitContext(ctx) {
      for (const fn of contextListeners) fn(ctx);
    },
    flush,
    async tickIntervals() {
      const entries = Array.from(intervals.values());
      for (const item of entries) item.fn();
      await flush();
    },
    async click(el) {
      assert.ok(el, "click target must exist");
      if (el.disabled) return;
      el.dispatchEvent({ type: "click" });
      await flush();
    },
  };
}

test("Static view invariants: zero Doctor UI, zero Proxy UI, monochrome Douyin SVG, frozen tokens, lowercase morning, zero <form>, zero innerHTML, zero external CDN", () => {
  const html = readViewFile("index.html");
  const css = readViewFile("style.css");
  const js = readViewFile("app.js");

  // 1. Monochrome Douyin SVG emblem (NEVER red!)
  assert.ok(html.includes(DOUYIN_ICON_PATH), "view/index.html must include inline Douyin SVG mark");
  assert.equal(css.includes("#d92148"), false, "view/style.css must not use red #d92148");
  assert.equal(css.includes("#ff5273"), false, "view/style.css must not use red #ff5273");
  assert.match(css, /\.emblem\s*\{[^}]*color:\s*var\(--morning-foreground\)/, ".emblem must use var(--morning-foreground)");

  // 2. Only frozen --morning-* tokens in style.css
  const tokenRefs = [...css.matchAll(/var\(--morning-([a-z0-9-]+)/g)].map(m => m[1]);
  assert.ok(tokenRefs.length > 0);
  for (const token of tokenRefs) {
    assert.equal(
      FROZEN_MORNING_TOKENS.has(token),
      true,
      `view/style.css uses non-frozen token --morning-${token}`,
    );
  }

  // 3. Zero Doctor UI and zero Proxy UI
  for (const [name, content] of [
    ["view/index.html", html],
    ["view/style.css", css],
    ["view/app.js", js],
  ]) {
    assert.equal(/doctor|run-doctor|服务检查|体检/i.test(content), false, `${name} must have ZERO Doctor UI`);
    assert.equal(/panel-proxy|data-nav="proxy"|proxy-get|proxy-set|proxy-test/i.test(content), false, `${name} must have ZERO Proxy UI`);
    assert.equal(/\bMorning\b/.test(content), false, `${name} must use lowercase morning`);
    assert.equal(content.includes("抖音私信"), false, `${name} must not contain 抖音私信`);
    const urls = content.match(/https?:\/\/[^\s"'`)]+/gi) || [];
    const externalUrls = urls.filter(u => u !== "http://www.w3.org/2000/svg");
    assert.deepEqual(externalUrls, [], `${name} must not load external HTTP(S) resources`);
    assert.equal(/\binnerHTML\b/.test(content), false, `${name} must not use innerHTML`);
  }

  // 4. Zero <form>, type="submit", or submit listeners
  assert.equal(/<form\b/i.test(html), false, "HTML must not use <form>");
  assert.equal(/type\s*=\s*["']submit["']/i.test(html), false, "HTML must not use type=submit");
  assert.equal(/addEventListener\s*\(\s*["']submit["']/.test(js), false, "JS must not register submit listeners");

  // 5. Exact 3 sidebar nav items + #sidebar-engine-foot + split pane
  assert.ok(html.includes('<mk-split-pane id="workspace-view" sidebar-width="216px" dock-breakpoint="960"'));
  const { document } = createMiniDOM(html);
  const sidebarNav = document.getElementById("sidebar-nav");
  const navTabs = sidebarNav.querySelectorAll("button[data-nav]").map(b => b.dataset.nav);
  assert.deepEqual(navTabs, ["overview", "accounts", "storage"]);
  const foot = document.getElementById("sidebar-engine-foot");
  assert.ok(foot, "must include #sidebar-engine-foot");
  assert.equal(foot.dataset.nav, "overview");

  // 6. Overview 3-tier structure
  assert.ok(document.getElementById("engine-card"), "must include #engine-card");
  assert.ok(document.getElementById("daemon-details-panel"), "must include #daemon-details-panel");
  assert.ok(document.getElementById("version-card"), "must include #version-card");
  assert.ok(document.getElementById("overview-storage-card"), "must include #overview-storage-card");
  assert.ok(document.getElementById("overview-accounts-card"), "must include #overview-accounts-card");
  assert.equal(document.getElementById("overview-proxy-card"), null, "must NOT include proxy overview card");
});

test("Onboarding view previews target version via engine-install checkOnly and supports manual details + install", async t => {
  const ui = mountPluginUI({
    locale: "en",
    callHandler: async (name, input) => {
      if (name === "status") {
        return { ok: true, installed: false, code: "not_installed", minEngineVersion: "0.0.1" };
      }
      if (name === "engine-install" && input?.checkOnly) {
        return { ok: true, installed: false, checkOnly: true, version: "0.0.1", platform: "darwin/arm64" };
      }
      return { ok: true };
    },
  });
  t.after(() => ui.cleanup());
  await ui.flush();

  assert.equal(ui.document.getElementById("onboarding-view").hidden, false);
  assert.equal(ui.document.getElementById("install-preview").hidden, false);
  assert.equal(ui.document.getElementById("install-preview-text").textContent, "douyin-engine v0.0.1 · darwin/arm64");
  assert.ok(ui.document.getElementById("manual-install-details"), "manual installation details must exist");
});

test("Overview 3-tier dashboard renders 0.0.0-dev Dev Build badge without outdated warning, strips 抖音 · prefix, and switches en/zh-Hans live", async t => {
  const ui = mountPluginUI({
    locale: "en",
    callHandler: async name => {
      if (name === "status") {
        return {
          ok: true,
          installed: true,
          version: "0.0.0-dev",
          engineVersion: "0.0.0-dev",
          minEngineVersion: "0.0.1",
          engineOutdated: false,
          serviceRunning: true,
          controlSocketReachable: true,
          dataDir: "/tmp/synthetic/douyin",
          controlSock: "/tmp/synthetic/douyin/control.sock",
          service: {
            name: "daemon",
            phase: "running",
            desiredState: "running",
            restartCount: 0,
            startedAt: new Date(Date.now() - 120000).toISOString(),
          },
          totalMediaCacheBytes: 6144,
          totalMediaFiles: 3,
          accounts: [
            {
              id: "dy_1001",
              nickname: "WorkMain",
              displayName: "抖音 · WorkMain",
              enabled: true,
              running: true,
              online: true,
              channelId: "ch_1",
              authState: "ready",
              remainingDays: 14,
              mediaFiles: 3,
              dbStats: { sizeBytes: 4096, conversations: 5, messages: 120, mediaCacheBytes: 6144 },
            },
          ],
        };
      }
      if (name === "storage-stats") {
        return {
          ok: true,
          totalBytes: 10240,
          dbBytes: 4096,
          mediaCacheBytes: 6144,
          accounts: [
            { accountId: "dy_1001", displayName: "抖音 · WorkMain", dbBytes: 4096, mediaCacheBytes: 6144, mediaFileCount: 3, totalBytes: 10240 },
          ],
        };
      }
      return { ok: true };
    },
  });
  t.after(() => ui.cleanup());
  await ui.flush();

  assert.equal(ui.document.getElementById("workspace-view").hidden, false);
  assert.equal(ui.document.getElementById("engine-min-version-warn").hidden, true, "0.0.0-dev must NEVER show outdated warning");
  assert.equal(ui.document.getElementById("kv-version").textContent, "v0.0.0-dev");
  assert.equal(ui.document.getElementById("version-badge").hidden, false);
  assert.equal(ui.document.getElementById("version-badge").textContent, "Dev Build");
  assert.equal(ui.document.getElementById("engine-link-a").dataset.on, "1");
  assert.equal(ui.document.getElementById("engine-link-b").dataset.on, "1");
  assert.equal(ui.document.getElementById("overview-storage-total").textContent, "10.0 KB");
  assert.equal(ui.document.getElementById("sidebar-engine-ver").textContent, "v0.0.0-dev");
  assert.equal(
    ui.calls.filter(c => c.name === "storage-stats").length,
    0,
    "Overview initial load must derive storage summary from status without calling storage-stats",
  );

  // Opening Storage tab triggers fresh storage-stats disk scan
  await ui.click(ui.document.querySelectorAll('button[data-nav="storage"]')[0]);
  assert.equal(
    ui.calls.filter(c => c.name === "storage-stats").length,
    1,
    "Opening Storage tab must invoke storage-stats for fresh disk scan",
  );
  await ui.click(ui.document.querySelectorAll('button[data-nav="overview"]')[0]);

  // Overview accounts rows strip "抖音 · " prefix
  const rowsText = ui.document.getElementById("overview-accounts-rows").textContent;
  assert.ok(rowsText.includes("WorkMain"));
  assert.equal(rowsText.includes("抖音 · "), false, "must strip '抖音 · ' prefix from display name");

  // Toggle daemon details panel
  const detailsBtn = ui.document.getElementById("btn-daemon-details");
  const detailsPanel = ui.document.getElementById("daemon-details-panel");
  assert.equal(detailsPanel.hidden, true);
  await ui.click(detailsBtn);
  assert.equal(detailsPanel.hidden, false);
  assert.equal(detailsBtn.getAttribute("aria-expanded"), "true");

  // Switch locale live to zh-Hans
  ui.emitContext({ locale: "zh-Hans" });
  await ui.flush();
  assert.equal(ui.document.documentElement.lang, "zh-Hans");
  assert.equal(ui.document.getElementById("version-badge").textContent, "开发版");
  assert.equal(ui.document.getElementById("sidebar-engine-text").textContent, "引擎运行中");
});

test("M2 (UI): single-account cache clean confirmation binds target snapshot and never widens to all accounts if target disappears", async t => {
  let currentAccounts = [
    {
      id: "dy_1001",
      label: "账号A",
      nickname: "user1001",
      enabled: true,
      running: true,
      online: true,
      authState: "ready",
      dbStats: { conversations: 1, messages: 2, mediaCacheBytes: 1024 },
    },
    {
      id: "dy_2002",
      label: "账号B",
      nickname: "user2002",
      enabled: true,
      running: true,
      online: true,
      authState: "ready",
      dbStats: { conversations: 1, messages: 2, mediaCacheBytes: 2048 },
    },
  ];
  const cleanPayloads = [];

  const ui = mountPluginUI({
    locale: "zh-Hans",
    callHandler: async (name, input) => {
      if (name === "status") {
        return {
          ok: true,
          installed: true,
          version: "0.0.1",
          serviceRunning: true,
          controlSocketReachable: true,
          service: { name: "daemon", phase: "running", desiredState: "running" },
          accounts: currentAccounts,
        };
      }
      if (name === "storage-stats") {
        return {
          ok: true,
          totalBytes: 4096,
          dbBytes: 1024,
          mediaCacheBytes: 3072,
          accounts: currentAccounts.map(a => ({
            accountId: a.id,
            displayName: a.label,
            dbBytes: 512,
            mediaCacheBytes: a.dbStats.mediaCacheBytes,
            mediaFileCount: 1,
            totalBytes: 512 + a.dbStats.mediaCacheBytes,
          })),
        };
      }
      if (name === "storage-clean") {
        cleanPayloads.push({ ...input });
        return { ok: true, target: "media", filesRemoved: 1, bytesFreed: 1024 };
      }
      return { ok: true };
    },
  });
  t.after(() => ui.cleanup());
  await ui.flush();

  const storageNav = ui.document.querySelectorAll('button[data-nav="storage"]')[0];
  await ui.click(storageNav);

  const select = ui.document.getElementById("clean-account");
  select.value = "dy_1001";
  select.dispatchEvent({ type: "change" });
  await ui.flush();

  await ui.click(ui.document.getElementById("btn-storage-clean"));
  const confirmBar = ui.document.getElementById("storage-clean-confirm");
  assert.equal(confirmBar.hidden, false);
  assert.ok(ui.document.getElementById("storage-clean-confirm-text").textContent.includes("账号A"));

  // Account A disappears before confirmation
  currentAccounts = currentAccounts.filter(a => a.id !== "dy_1001");
  await ui.tickIntervals();

  assert.equal(confirmBar.hidden, true, "M2: confirmation bar must dismiss when target account disappears");
  const notice = ui.document.getElementById("notice");
  assert.equal(notice.hidden, false);
  assert.ok(notice.textContent.includes("账号A"));

  const execBtn = ui.document.querySelectorAll('button[data-action="storage-clean-exec"]')[0];
  await ui.click(execBtn);
  assert.equal(cleanPayloads.length, 0, "M2: must NEVER widen cleanup to all accounts");

  // Snapshot-bound confirmation ignores stale DOM select value mutation
  select.value = "dy_2002";
  select.dispatchEvent({ type: "change" });
  await ui.click(ui.document.getElementById("btn-storage-clean"));
  select.value = "";
  await ui.click(execBtn);
  assert.deepEqual(cleanPayloads, [{ target: "media", accountId: "dy_2002" }]);
});

test("M8 (UI): sync button disabled until online+ready and failed sync shows danger error notice", async t => {
  const accounts = [
    {
      id: "dy_connecting",
      label: "连接中账号",
      enabled: true,
      running: true,
      online: false,
      authState: "ready",
      dbStats: { conversations: 0, messages: 0, mediaCacheBytes: 0 },
    },
    {
      id: "dy_unauth",
      label: "未登录账号",
      enabled: true,
      running: true,
      online: true,
      authState: "unconfigured",
      dbStats: { conversations: 0, messages: 0, mediaCacheBytes: 0 },
    },
    {
      id: "dy_ready",
      label: "就绪账号",
      enabled: true,
      running: true,
      online: true,
      authState: "ready",
      dbStats: { conversations: 2, messages: 10, mediaCacheBytes: 0 },
    },
  ];

  const ui = mountPluginUI({
    locale: "zh-Hans",
    callHandler: async name => {
      if (name === "status") {
        return {
          ok: true,
          installed: true,
          version: "0.0.1",
          serviceRunning: true,
          controlSocketReachable: true,
          service: { name: "daemon", phase: "running", desiredState: "running" },
          accounts,
        };
      }
      if (name === "account-control") {
        return {
          ok: false,
          code: "sync_failed",
          error: "channel_offline: 账号连接中断",
          accountId: "dy_ready",
        };
      }
      return { ok: true };
    },
  });
  t.after(() => ui.cleanup());
  await ui.flush();

  await ui.click(ui.document.querySelectorAll('button[data-nav="accounts"]')[0]);

  const syncBtns = ui.document.querySelectorAll('button[data-op="sync"]');
  const byAcct = new Map(syncBtns.map(b => [b.dataset.accountId, b]));
  assert.equal(byAcct.get("dy_connecting").disabled, true);
  assert.equal(byAcct.get("dy_unauth").disabled, true);
  assert.equal(byAcct.get("dy_ready").disabled, false);

  await ui.click(byAcct.get("dy_ready"));
  const notice = ui.document.getElementById("notice");
  assert.equal(notice.hidden, false);
  assert.equal(notice.dataset.tone, "danger");
  assert.ok(notice.textContent.includes("channel_offline"));
});

test("M9 (UI): 2s polling preserves inline edit drafts/focus & purge checkbox, and manual refresh immediately re-enables buttons", async t => {
  const accounts = [
    {
      id: "dy_1001",
      label: "旧备注",
      nickname: "user1001",
      enabled: true,
      running: true,
      online: false, // transitional -> 2000ms polling
      authState: "ready",
      dbStats: { conversations: 1, messages: 5, mediaCacheBytes: 0 },
    },
    {
      id: "dy_ready",
      label: "在线号",
      nickname: "user_ready",
      enabled: true,
      running: true,
      online: true,
      authState: "ready",
      dbStats: { conversations: 3, messages: 20, mediaCacheBytes: 0 },
    },
  ];

  const ui = mountPluginUI({
    locale: "zh-Hans",
    callHandler: async name => {
      if (name === "status") {
        return {
          ok: true,
          installed: true,
          version: "0.0.1",
          serviceRunning: true,
          controlSocketReachable: true,
          service: { name: "daemon", phase: "running", desiredState: "running" },
          accounts,
        };
      }
      return { ok: true };
    },
  });
  t.after(() => ui.cleanup());
  await ui.flush();

  await ui.click(ui.document.querySelectorAll('button[data-nav="accounts"]')[0]);

  const editOpenBtn = ui.document
    .querySelectorAll('button[data-action="account-edit-open"]')
    .find(b => b.dataset.accountId === "dy_1001");
  await ui.click(editOpenBtn);

  const labelInput = ui.document.getElementById("edit-label-dy_1001");
  const rawInput = ui.document.getElementById("edit-raw-dy_1001");
  labelInput.value = "新备注草稿";
  labelInput.dispatchEvent({ type: "input" });
  rawInput.value = "sessionid=draft_secret_value";
  rawInput.focus();
  rawInput.setSelectionRange(5, 10);
  rawInput.dispatchEvent({ type: "input" });

  await ui.tickIntervals();

  const labelAfter = ui.document.getElementById("edit-label-dy_1001");
  const rawAfter = ui.document.getElementById("edit-raw-dy_1001");
  assert.equal(labelAfter.value, "新备注草稿");
  assert.equal(rawAfter.value, "sessionid=draft_secret_value");
  assert.equal(ui.document.activeElement, rawAfter);
  assert.equal(rawAfter.selectionStart, 5);
  assert.equal(rawAfter.selectionEnd, 10);

  await ui.click(ui.document.querySelectorAll('button[data-action="account-edit-cancel"]')[0]);

  const removeConfirmBtn = ui.document
    .querySelectorAll('button[data-action="account-confirm"]')
    .find(b => b.dataset.accountId === "dy_1001" && b.dataset.op === "remove");
  await ui.click(removeConfirmBtn);

  const purgeChk = ui.document.getElementById("purge-dy_1001");
  purgeChk.checked = true;
  purgeChk.dispatchEvent({ type: "change" });

  await ui.tickIntervals();
  assert.equal(ui.document.getElementById("purge-dy_1001").checked, true);

  await ui.click(ui.document.querySelectorAll('button[data-action="account-confirm-cancel"]')[0]);

  // Manual refresh immediately re-enables account action buttons
  await ui.click(ui.document.querySelectorAll('button[data-action="refresh-status"]')[0]);
  const stopReadyBtn = ui.document
    .querySelectorAll('button[data-op="stop"]')
    .find(b => b.dataset.accountId === "dy_ready");
  const syncReadyBtn = ui.document
    .querySelectorAll('button[data-op="sync"]')
    .find(b => b.dataset.accountId === "dy_ready");
  assert.equal(stopReadyBtn.disabled, false);
  assert.equal(syncReadyBtn.disabled, false);
});

test("Accounts UI: Add Account sends account-add, clears credential input, and reports auto-started engine", async t => {
  const received = [];
  const ui = mountPluginUI({
    locale: "en",
    callHandler: async (name, input) => {
      received.push({ name, input });
      if (name === "status") {
        return {
          ok: true,
          installed: true,
          version: "0.0.1",
          serviceRunning: false,
          controlSocketReachable: false,
          service: { name: "daemon", phase: "stopped", desiredState: "stopped" },
          accounts: [],
        };
      }
      if (name === "account-add") {
        return {
          ok: true,
          created: true,
          autoStarted: true,
          account: { id: "dy_3003", label: "Ops", displayName: "Ops" },
        };
      }
      return { ok: true };
    },
  });
  t.after(() => ui.cleanup());
  await ui.flush();

  await ui.click(ui.document.querySelectorAll('button[data-nav="accounts"]')[0]);
  await ui.click(ui.document.getElementById("btn-toggle-add"));
  assert.equal(ui.document.getElementById("add-account-card").hidden, false);

  const labelEl = ui.document.getElementById("add-label-input");
  const rawEl = ui.document.getElementById("add-raw-input");
  labelEl.value = "Ops";
  rawEl.value = "sessionid=synth_add_token_123456";
  await ui.click(ui.document.getElementById("btn-account-add-submit"));

  const addCall = received.find(c => c.name === "account-add");
  assert.deepEqual(addCall.input, { raw: "sessionid=synth_add_token_123456", label: "Ops" });
  assert.equal(rawEl.value, "", "credential textarea must be cleared after add");
  assert.equal(ui.document.getElementById("add-account-card").hidden, true);
  assert.ok(ui.document.getElementById("notice").textContent.includes("Ops"));
});

test("M3 (UI): Overview storage card shows unavailable (not 0 B, not stuck loading) on service_unreachable and ok=false, then recovers", async t => {
  // (a) ok=true with service_unreachable placeholder zeroes -> must show "—" / unavailable, NEVER "0 B"!
  let currentStatus = {
    ok: true,
    installed: true,
    version: "0.0.1",
    serviceRunning: false,
    controlSocketReachable: false,
    service: { name: "daemon", phase: "running", desiredState: "running" },
    totalMediaCacheBytes: 0,
    totalMediaFiles: 0,
    accounts: [
      {
        id: "dy_1001",
        nickname: "AcctA",
        enabled: true,
        running: false,
        online: false,
        authState: "unconfigured",
        lastError: "service_unreachable: daemon.lock is held but control IPC is unreachable",
        dbStats: { sizeBytes: 0, conversations: 0, messages: 0, mediaCacheBytes: 0 },
      },
    ],
  };

  const uiA = mountPluginUI({
    locale: "zh-Hans",
    callHandler: async name => {
      if (name === "status") return currentStatus;
      return { ok: true };
    },
  });
  t.after(() => uiA.cleanup());
  await uiA.flush();

  assert.equal(uiA.calls.filter(c => c.name === "storage-stats").length, 0);
  assert.equal(uiA.document.getElementById("overview-storage-total").textContent, "—");
  assert.equal(uiA.document.getElementById("overview-storage-breakdown").textContent, "存储统计暂不可用");

  // Once status recovers, Overview renders real storage values cleanly.
  currentStatus = {
    ok: true,
    installed: true,
    version: "0.0.1",
    serviceRunning: true,
    controlSocketReachable: true,
    service: { name: "daemon", phase: "running", desiredState: "running" },
    totalMediaCacheBytes: 2048,
    totalMediaFiles: 2,
    accounts: [
      {
        id: "dy_1001",
        nickname: "AcctA",
        enabled: true,
        running: true,
        online: true,
        authState: "ready",
        dbStats: { sizeBytes: 4096, conversations: 3, messages: 20, mediaCacheBytes: 2048 },
      },
    ],
  };
  await uiA.tickIntervals();
  assert.equal(uiA.document.getElementById("overview-storage-total").textContent, "6.0 KB");
  assert.ok(uiA.document.getElementById("overview-storage-breakdown").textContent.includes("4.0 KB"));

  // (b) ok=false, installed=true -> must show "—" / unavailable (NOT stuck on "Loading storage stats…")!
  const uiB = mountPluginUI({
    locale: "en",
    callHandler: async name => {
      if (name === "status") {
        return {
          ok: false,
          installed: true,
          code: "command_failed",
          error: "engine control unreachable",
          service: { name: "daemon", phase: "running", desiredState: "running" },
        };
      }
      return { ok: true };
    },
  });
  t.after(() => uiB.cleanup());
  await uiB.flush();

  assert.equal(uiB.calls.filter(c => c.name === "storage-stats").length, 0);
  assert.equal(uiB.document.getElementById("overview-storage-total").textContent, "—");
  assert.equal(uiB.document.getElementById("overview-storage-breakdown").textContent, "Storage stats unavailable");
});

test("Opus M3 + Codex R2 M3 (UI): statsAvailable=false renders unavailable (never 0 B) and failed storage-stats clears loading before render", async t => {
  // (1) storageStatsAvailable=false / account.statsAvailable=false (e.g., corrupt DB or user_version=99)
  const uiCorrupt = mountPluginUI({
    locale: "zh-Hans",
    callHandler: async name => {
      if (name === "status") {
        return {
          ok: true,
          installed: true,
          version: "0.0.1",
          serviceRunning: false,
          controlSocketReachable: false,
          storageStatsAvailable: false,
          service: { name: "daemon", phase: "stopped", desiredState: "stopped" },
          totalMediaCacheBytes: 0,
          totalMediaFiles: 0,
          accounts: [
            {
              id: "dy_1001",
              nickname: "CorruptAcct",
              enabled: true,
              running: false,
              online: false,
              authState: "ready",
              statsAvailable: false,
              lastError: "open local database failed: database schema version is newer than supported",
              dbStats: { sizeBytes: 0, conversations: 0, messages: 0, mediaCacheBytes: 0 },
            },
          ],
        };
      }
      if (name === "storage-stats") {
        throw new Error("storage stats failed: database corrupt");
      }
      return { ok: true };
    },
  });
  t.after(() => uiCorrupt.cleanup());
  await uiCorrupt.flush();

  assert.equal(uiCorrupt.document.getElementById("overview-storage-total").textContent, "—");
  assert.equal(uiCorrupt.document.getElementById("overview-storage-breakdown").textContent, "存储统计暂不可用");

  // (2) Open Overview -> switch to Storage -> storage-stats fails -> switch back to Overview
  // Must immediately show "存储统计暂不可用" (NEVER stuck on "正在统计本地存储…")!
  await uiCorrupt.click(uiCorrupt.document.querySelectorAll('button[data-nav="storage"]')[0]);
  await uiCorrupt.click(uiCorrupt.document.querySelectorAll('button[data-nav="overview"]')[0]);
  assert.equal(uiCorrupt.document.getElementById("overview-storage-total").textContent, "—");
  assert.equal(
    uiCorrupt.document.getElementById("overview-storage-breakdown").textContent,
    "存储统计暂不可用",
    "failed storage-stats must clear storageLoading before rendering so Overview never gets stuck loading",
  );
});
