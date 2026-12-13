/**
 * 账单雷达 ST-CacheRadar v1.9.2
 * Author: 太一
 *
 * Pure frontend SillyTavern extension (Gemini 4 specialized, multi-provider compatible):
 * - Passively parses Gemini usageMetadata (cachedContentTokenCount & thoughtsTokenCount),
 *   Claude (cache_read/cache_creation_input_tokens), and OpenAI/DeepSeek usage without double-counting reasoning tokens.
 * - Matches concurrent requests via FIFO fingerprint queue (prevents background quiet/summary calls from colliding).
 * - Multi-swipe safe (syncs swipe_info[swipe_id].extra and listens to MESSAGE_SWIPED).
 * - Non-destructive Gemini 4 2-token "OK" lock (multimodal-safe, excludes quiet/json_schema/image models).
 * - Automatic root-cause cache-miss attribution, mid-chat shift detection, privacy-safe AI Debug Pack,
 *   cost breakdown bar, TTFT/total timing, 10-turn health strip, and read-only Preset Hygiene Audit.
 */

(() => {
    'use strict';

    const EXT_KEY = 'ST_CacheRadar';
    const VERSION = '1.9.2';
    const AUTHOR = '太一';
    const OK_LOCK_REGEX = /single (?:brief check|token)\s*\("OK"\)|immediately.*?"OK"|end native\/internal thinking immediately/i;
    const OK_LOCK_TEXT = '\n\n[Internal Thinking Limit]\n- End native/internal thinking IMMEDIATELY after a single brief check ("OK").\n- If the active preset specifies a visible thinking/scratchpad tag, put all planning there; otherwise begin the reply directly without lengthy hidden reasoning.';

    // Reference pricing table ($ per 1M tokens) — relays can adjust via priceMultiplier
    const MODEL_PRICING = [
        { match: /gemini[-_]?4[-_]?argon|gemini[-_]?4[-_]?carbon/i, inRate: 4.0, cacheRate: 0.20, outRate: 20.0, over200kMult: 2, defaultTtlSec: 300, label: 'Gemini 4 Argon' },
        { match: /gemini[-_]?4[-_]?neon/i, inRate: 3.0, cacheRate: 0.15, outRate: 15.0, over200kMult: 1, defaultTtlSec: 300, label: 'Gemini 4 Neon' },
        { match: /gemini[-_]?4[-_]?hydrogen/i, inRate: 1.5, cacheRate: 0.075, outRate: 7.5, over200kMult: 1, defaultTtlSec: 300, label: 'Gemini 4 Hydrogen' },
        { match: /gemini-3\.5-flash-lite|gemini-3\.1-flash-lite|gemini-2\.5-flash-lite/i, inRate: 0.10, cacheRate: 0.01, outRate: 0.40, over200kMult: 1, defaultTtlSec: 300, label: 'Gemini Flash-Lite' },
        { match: /gemini-3\.[5-9]-flash/i, inRate: 1.50, cacheRate: 0.15, outRate: 9.00, over200kMult: 1, defaultTtlSec: 300, label: 'Gemini 3.5+ Flash' },
        { match: /gemini-3.*flash|gemini-2\.5-flash/i, inRate: 0.30, cacheRate: 0.03, outRate: 2.50, over200kMult: 1, defaultTtlSec: 300, label: 'Gemini Flash' },
        { match: /gemini-3.*pro|gemini-2\.5-pro/i, inRate: 1.25, cacheRate: 0.125, outRate: 10.0, over200kMult: 2, defaultTtlSec: 300, label: 'Gemini Pro' },
        { match: /claude-opus-4|claude-4-opus/i, inRate: 15.0, cacheRate: 1.50, outRate: 75.0, over200kMult: 1, defaultTtlSec: 300, label: 'Claude Opus' },
        { match: /claude.*sonnet/i, inRate: 3.0, cacheRate: 0.30, outRate: 15.0, over200kMult: 1, defaultTtlSec: 300, label: 'Claude Sonnet' },
        { match: /claude.*haiku/i, inRate: 0.80, cacheRate: 0.08, outRate: 4.0, over200kMult: 1, defaultTtlSec: 300, label: 'Claude Haiku' },
        { match: /deepseek-reasoner|deepseek-r1/i, inRate: 0.55, cacheRate: 0.14, outRate: 2.19, over200kMult: 1, defaultTtlSec: 600, label: 'DeepSeek R1' },
        { match: /deepseek/i, inRate: 0.28, cacheRate: 0.028, outRate: 0.42, over200kMult: 1, defaultTtlSec: 600, label: 'DeepSeek' },
        { match: /gpt-5|gpt-4\.1|gpt-4o/i, inRate: 2.50, cacheRate: 0.625, outRate: 10.0, over200kMult: 1, defaultTtlSec: 300, label: 'OpenAI GPT' },
    ];

    const DEFAULT_SETTINGS = {
        enabled: true,
        theme: 'emerald',
        hideMoneyMode: false,
        geminiOnlyMode: false,
        autoOkLock: true,
        showMessagePill: true,
        showFloatingChip: true,
        chipCollapsed: false,
        showAlertToast: true,
        showUsd: true,
        includeDebugSnippet: false,
        usdToRmb: 6.68,
        priceMultiplier: 1.0,
        multiplierBySource: {},
        balanceEnabled: false,
        balanceUsd: null,
        balanceInitUsd: null,
        balanceUpdatedAt: 0,
        rateVersion: '2026-12',
        defaultInRate: 3.0,
        defaultCacheRate: 0.15,
        defaultOutRate: 15.0,
        thoughtsWarnThreshold: 150,
        pitfallChecklist: {},
        stats: {
            todayDate: '',
            todayUsd: 0,
            todaySavedUsd: 0,
            todayTurns: 0,
            todayHitTurns: 0,
            totalUsd: 0,
            totalSavedUsd: 0,
            totalTurns: 0,
            totalHitTurns: 0,
            observedMaxHitGapSec: 0,
            observedMinTimeoutMissGapSec: 0,
            baselineTurn: null,
            optimizedTurn: null,
        },
        history: [], // recent 30 records (slim)
    };

    // Runtime-only state (not persisted)
    const runtime = {
        pendingSnapshots: [], // FIFO queue for safe concurrent matching
        lastSnapshotByScope: new Map(), // `${chatKey}::${model}` -> full snapshot
        lastRecord: null, // full in-memory record (with snippets for local display)
        lastTurnFinishedAt: 0,
        lastTurnModel: '',
        lastTurnTtlSec: 540,
        pendingAttachRecord: null,
        awaitingMainFetch: false,
        mainGenReqType: 'normal',
        noUsageStreak: 0,
        timerId: null,
        chatObserver: null,
        chatObserverTarget: null,
        observerDebounceId: null,
        debugLog: [], // privacy-safe ring buffer of recent 45 runtime events
    };

    function pushDebugLog(tag, detail) {
        try {
            const d = new Date();
            const hh = String(d.getHours()).padStart(2, '0');
            const mm = String(d.getMinutes()).padStart(2, '0');
            const ss = String(d.getSeconds()).padStart(2, '0');
            const line = `[${hh}:${mm}:${ss}] [${tag}] ${String(detail || '')}`;
            runtime.debugLog.push(line);
            if (runtime.debugLog.length > 45) runtime.debugLog.shift();
            const box = document.getElementById('stcr-log-box');
            if (box && box.classList.contains('stcr-open')) {
                refreshDebugLogView();
            }
        } catch {}
    }

    function buildExportableDebugLog() {
        const s = getSettings();
        const oai = getCtx()?.chatCompletionSettings;
        const src = getActiveSourceName();
        const model = getActiveModelName() || '(unknown)';
        const chipEl = document.getElementById('stcr-floating-chip');
        const header = [
            `=== ST-CacheRadar v${VERSION} 脱敏排障日志 ===`,
            `time=${new Date().toISOString()} | source=${src} | model=${model} | theme=${s.theme || 'emerald'}`,
            `enabled=${Boolean(s.enabled)} | pill=${Boolean(s.showMessagePill)} | chip=${Boolean(s.showFloatingChip)} | geminiOnly=${Boolean(s.geminiOnlyMode)} | autoOkLock=${Boolean(s.autoOkLock)}`,
            `stream_openai=${oai ? String(oai.stream_openai) : 'n/a'} | use_sysprompt=${oai ? String(oai.use_sysprompt) : 'n/a'} | mult=${getEffectiveMultiplier(src, s)} | rate=${s.usdToRmb}`,
            `noUsageStreak=${runtime.noUsageStreak} | pendingSnaps=${runtime.pendingSnapshots.length} | lastTs=${runtime.lastTurnFinishedAt} | chipDOM=${chipEl ? (chipEl.className || 'emptyCls') + ':' + chipEl.textContent.replace(/\s+/g, '') : 'missing'}`,
        ];
        const hist = (s.history || []).slice(0, 6).map((h, i) =>
            `  [${i}] ${h.model} | in=${h.promptTokens} cached=${h.cachedTokens}(${h.hitPct}%) out=${h.outputTokens} think=${h.thoughtsTokens} | main=${h.isMainChatCall !== false} | code=${h.diag?.code || '-'}`
        );
        return [
            ...header,
            '',
            '--- 最近运行事件 (最新在下) ---',
            ...(runtime.debugLog.length ? runtime.debugLog : ['(当前页面尚无运行事件，发 1 条消息后会实时记录)']),
            '',
            '--- 最近 6 条已存账单 ---',
            ...(hist.length ? hist : ['(暂无已存账单)']),
        ].join('\n');
    }

    function refreshDebugLogView() {
        const pre = document.getElementById('stcr-log-pre');
        if (pre) pre.textContent = buildExportableDebugLog();
    }

    function getCtx() {
        return typeof SillyTavern !== 'undefined' && typeof SillyTavern.getContext === 'function'
            ? SillyTavern.getContext()
            : null;
    }

    function getTodayStr() {
        const d = new Date();
        return `${d.getFullYear()}-${String(d.getMonth() + 1).padStart(2, '0')}-${String(d.getDate()).padStart(2, '0')}`;
    }

    function getSettings() {
        const ctx = getCtx();
        if (!ctx) return JSON.parse(JSON.stringify(DEFAULT_SETTINGS));
        const ext = ctx.extensionSettings;
        if (!ext[EXT_KEY] || typeof ext[EXT_KEY] !== 'object') {
            ext[EXT_KEY] = JSON.parse(JSON.stringify(DEFAULT_SETTINGS));
        }
        const s = ext[EXT_KEY];
        for (const [k, v] of Object.entries(DEFAULT_SETTINGS)) {
            if (s[k] === undefined) s[k] = JSON.parse(JSON.stringify(v));
        }
        if (s.rateVersion !== '2026-12') {
            if (Number(s.usdToRmb) === 7.25) s.usdToRmb = 6.68;
            s.rateVersion = '2026-12';
        }
        if (!s.stats || typeof s.stats !== 'object') {
            s.stats = JSON.parse(JSON.stringify(DEFAULT_SETTINGS.stats));
        }
        const today = getTodayStr();
        if (s.stats.todayDate !== today) {
            s.stats.todayDate = today;
            s.stats.todayUsd = 0;
            s.stats.todaySavedUsd = 0;
            s.stats.todayTurns = 0;
            s.stats.todayHitTurns = 0;
        }
        if (!Array.isArray(s.history)) s.history = [];
        return s;
    }

    function saveSettings() {
        try {
            const ctx = getCtx();
            if (ctx && typeof ctx.saveSettingsDebounced === 'function') {
                ctx.saveSettingsDebounced();
            }
        } catch {}
    }

    function fnv1aHash(str) {
        let h = 0x811c9dc5;
        for (let i = 0; i < str.length; i++) {
            h ^= str.charCodeAt(i);
            h = Math.imul(h, 0x01000193);
        }
        return (h >>> 0).toString(16).padStart(8, '0');
    }

    function escapeHtml(str) {
        return String(str ?? '')
            .replace(/&/g, '&amp;')
            .replace(/</g, '&lt;')
            .replace(/>/g, '&gt;')
            .replace(/"/g, '&quot;');
    }

    function execCommandCopy(text) {
        let ta = null;
        const prevFocus = document.activeElement;
        try {
            ta = document.createElement('textarea');
            ta.value = String(text ?? '');
            ta.setAttribute('readonly', '');
            ta.style.position = 'fixed';
            ta.style.top = '0';
            ta.style.left = '-9999px';
            ta.style.width = '2em';
            ta.style.height = '2em';
            ta.style.fontSize = '16px';
            ta.style.padding = '0';
            ta.style.border = 'none';
            ta.style.outline = 'none';
            ta.style.boxShadow = 'none';
            ta.style.background = 'transparent';
            ta.style.opacity = '0';
            ta.style.pointerEvents = 'none';
            ta.style.userSelect = 'text';
            ta.style.webkitUserSelect = 'text';
            ta.style.zIndex = '-1';
            document.body.appendChild(ta);
            ta.focus({ preventScroll: true });
            ta.select();
            ta.setSelectionRange(0, ta.value.length);
            const ok = document.execCommand('copy');
            document.body.removeChild(ta);
            prevFocus?.focus?.({ preventScroll: true });
            return Boolean(ok);
        } catch {
            if (ta && ta.parentNode) ta.parentNode.removeChild(ta);
            try { prevFocus?.focus?.({ preventScroll: true }); } catch {}
            return false;
        }
    }

    function showManualCopyModal(text, titleText = '📋 请长按或全选复制（当前非 HTTPS 环境限制自动剪贴板）') {
        let overlay = document.getElementById('stcr-copy-overlay');
        if (!overlay) {
            overlay = document.createElement('div');
            overlay.id = 'stcr-copy-overlay';
            overlay.innerHTML = `
                <div class="stcr-copy-modal" role="dialog" aria-label="手动复制内容">
                    <div style="display:flex;justify-content:space-between;align-items:center;gap:8px;">
                        <b id="stcr-copy-modal-title" style="font-size:13.5px;"></b>
                        <button type="button" class="stcr-adv-close" id="stcr-copy-modal-close" title="关闭">×</button>
                    </div>
                    <textarea class="stcr-copy-ta" id="stcr-copy-modal-ta" readonly></textarea>
                    <div style="display:flex;justify-content:flex-end;gap:8px;margin-top:10px;">
                        <button type="button" class="stcr-btn stcr-btn-primary" id="stcr-copy-modal-select" style="color:#fff;">📋 全选并尝试复制</button>
                        <button type="button" class="stcr-btn" id="stcr-copy-modal-done" style="color:#e2e8f0;">关闭</button>
                    </div>
                </div>
            `;
            overlay.addEventListener('click', (e) => {
                if (e.target === overlay) overlay.classList.remove('stcr-open');
            });
            overlay.querySelector('#stcr-copy-modal-close')?.addEventListener('click', () => overlay.classList.remove('stcr-open'));
            overlay.querySelector('#stcr-copy-modal-done')?.addEventListener('click', () => overlay.classList.remove('stcr-open'));
            overlay.querySelector('#stcr-copy-modal-select')?.addEventListener('click', () => {
                const ta = overlay.querySelector('#stcr-copy-modal-ta');
                if (!ta) return;
                ta.focus();
                ta.select();
                ta.setSelectionRange(0, ta.value.length);
                let ok = false;
                try { ok = document.execCommand('copy'); } catch {}
                if (ok && typeof toastr !== 'undefined') {
                    toastr.success('已复制到剪贴板！', '账单雷达');
                    overlay.classList.remove('stcr-open');
                } else if (typeof toastr !== 'undefined') {
                    toastr.info('已全选文本，请按 Ctrl+C 或长按菜单复制', '账单雷达');
                }
            });
            document.body.appendChild(overlay);
        }
        const titleEl = overlay.querySelector('#stcr-copy-modal-title');
        const taEl = overlay.querySelector('#stcr-copy-modal-ta');
        if (titleEl) titleEl.textContent = titleText;
        if (taEl) taEl.value = String(text ?? '');
        overlay.classList.add('stcr-open');
        setTimeout(() => {
            if (taEl) {
                taEl.focus();
                taEl.select();
                taEl.setSelectionRange(0, taEl.value.length);
            }
        }, 30);
    }

    async function copyTextReliable(text, okMsg = '已复制到剪贴板！') {
        const str = String(text ?? '');
        // On non-HTTPS / LAN HTTP, run execCommand synchronously FIRST before any await loses user gesture activation
        if (!window.isSecureContext || !navigator.clipboard || typeof navigator.clipboard.writeText !== 'function') {
            if (execCommandCopy(str)) {
                if (typeof toastr !== 'undefined') toastr.success(okMsg, '账单雷达');
                return 'execCommand';
            }
        }
        if (navigator.clipboard && typeof navigator.clipboard.writeText === 'function') {
            try {
                await navigator.clipboard.writeText(str);
                if (typeof toastr !== 'undefined') toastr.success(okMsg, '账单雷达');
                return 'clipboard';
            } catch {}
        }
        if (execCommandCopy(str)) {
            if (typeof toastr !== 'undefined') toastr.success(okMsg, '账单雷达');
            return 'execCommand';
        }
        showManualCopyModal(str);
        return 'modal';
    }

    function estimateTokensFromText(str) {
        const s = String(str || '');
        if (!s) return 0;
        let cjk = 0;
        for (let i = 0; i < s.length; i++) {
            const c = s.charCodeAt(i);
            if ((c >= 0x4e00 && c <= 0x9fff) || (c >= 0x3000 && c <= 0x303f) || (c >= 0xff00 && c <= 0xffef)) {
                cjk++;
            }
        }
        const rest = Math.max(0, s.length - cjk);
        return Math.max(1, Math.round(cjk * 0.78 + rest * 0.28));
    }

    function fmtDuration(sec) {
        sec = Math.max(0, Math.round(sec));
        if (sec < 60) return `${sec}秒`;
        const m = Math.floor(sec / 60);
        const s = sec % 60;
        if (m < 60) return s > 0 ? `${m}分${s}秒` : `${m}分钟`;
        const h = Math.floor(m / 60);
        const rm = m % 60;
        return `${h}小时${rm}分`;
    }

    function fmtSec(ms) {
        if (typeof ms !== 'number' || !Number.isFinite(ms) || ms <= 0) return '-';
        const s = ms / 1000;
        return s < 10 ? `${s.toFixed(1)}s` : `${Math.round(s)}s`;
    }

    function extractContentText(content) {
        if (typeof content === 'string') return content;
        if (Array.isArray(content)) {
            return content.map(part => {
                if (typeof part === 'string') return part;
                if (part?.type === 'text' && typeof part.text === 'string') return part.text;
                if (part?.type === 'image_url') return '[image]';
                return '';
            }).join('\n');
        }
        return JSON.stringify(content || '');
    }

    function getActiveSourceName() {
        return String(getCtx()?.chatCompletionSettings?.chat_completion_source || '').toLowerCase() || 'default';
    }

    function getActiveModelName() {
        const oai = getCtx()?.chatCompletionSettings;
        if (!oai) return '';
        const src = String(oai.chat_completion_source || '').toLowerCase();
        if (src === 'makersuite' || src === 'vertexai') return String(oai.google_model || oai.vertexai_model || '');
        if (src === 'claude') return String(oai.claude_model || '');
        if (src === 'deepseek') return String(oai.deepseek_model || '');
        if (src === 'openrouter') return String(oai.openrouter_model || '');
        if (src === 'custom') return String(oai.custom_model || '');
        if (src === 'openai') return String(oai.openai_model || '');
        return String(oai.google_model || oai.openai_model || oai.custom_model || oai.claude_model || '');
    }

    function isGeminiModel(model, source = '') {
        const m = String(model || '').toLowerCase();
        const s = String(source || '').toLowerCase();
        if (m) return /gemini/i.test(m);
        return s === 'makersuite' || s === 'vertexai';
    }

    function isGemini4ThinkingModel(model) {
        const m = String(model || '');
        if (/-(?:image|tts|live|audio|embedding)\b/i.test(m)) return false;
        return /(?:^|[/:])gemini[-_]?4/i.test(m) || /gemini[-_]?4/i.test(m);
    }

    function isExplicitReasoningModel(model) {
        const m = String(model || '');
        return /deepseek-reasoner|deepseek-r1|\bqwq\b|(?:^|[/:])o[134](?:-|$)|\bthinking\b/i.test(m);
    }

    function shouldMonitorModel(model, source, settings) {
        if (!settings?.enabled) return false;
        if (settings.geminiOnlyMode && !isGeminiModel(model, source)) return false;
        return true;
    }

    function getEffectiveMultiplier(source, settings) {
        const src = String(source || getActiveSourceName() || 'default').toLowerCase();
        const map = settings?.multiplierBySource;
        if (map && typeof map === 'object' && typeof map[src] === 'number' && map[src] > 0) {
            return map[src];
        }
        return Math.max(0.01, Number(settings?.priceMultiplier || 1.0));
    }

    function getPricing(model, promptTokens, settings, source = '') {
        const m = String(model || '');
        const mult = getEffectiveMultiplier(source, settings);
        const found = MODEL_PRICING.find(p => p.match.test(m));
        let inRate = (found ? found.inRate : Number(settings.defaultInRate || 3.0)) * mult;
        let cacheRate = (found ? found.cacheRate : Number(settings.defaultCacheRate || 0.15)) * mult;
        let outRate = (found ? found.outRate : Number(settings.defaultOutRate || 15.0)) * mult;
        const over200k = Boolean(found && found.over200kMult > 1 && promptTokens > 200000);
        if (over200k) {
            inRate *= found.over200kMult;
            cacheRate *= found.over200kMult;
            outRate *= found.over200kMult;
        }
        // Starting Jan 12, 2027, Google Gemini 4 API default minimum cache TTL is 5 minutes (300s)
        let defaultTtlSec = found ? found.defaultTtlSec : 300;
        if (isGemini4ThinkingModel(m) && Date.now() >= Date.UTC(2027, 0, 12)) {
            defaultTtlSec = 300;
        }
        return {
            inRate,
            cacheRate,
            outRate,
            mult,
            over200k,
            defaultTtlSec,
            label: found ? found.label : (m || 'Unknown'),
        };
    }

    function getCurrentChatKey() {
        const ctx = getCtx();
        if (!ctx) return 'unknown';
        const cid = ctx.characterId ?? ctx.groupId ?? 'none';
        const chatId = ctx.chatId ?? '';
        return `${cid}::${chatId}`;
    }

    function resolveActivePromptOrder(oai) {
        const orders = Array.isArray(oai?.prompt_order) ? oai.prompt_order : [];
        if (!orders.length) return { order: [], sourceId: null };
        const by100001 = orders.find(po => po?.character_id === 100001);
        if (by100001) return { order: by100001.order || [], sourceId: 100001 };
        const by100000 = orders.find(po => po?.character_id === 100000);
        if (by100000) return { order: by100000.order || [], sourceId: 100000 };
        const cid = Number(getCtx()?.characterId);
        if (Number.isFinite(cid)) {
            const byChar = orders.find(po => po?.character_id === cid);
            if (byChar) return { order: byChar.order || [], sourceId: cid };
        }
        return { order: orders[0]?.order || [], sourceId: orders[0]?.character_id ?? null };
    }

    function snapshotActivePresetState() {
        const ctx = getCtx();
        const oai = ctx?.chatCompletionSettings;
        if (!oai) return { presetName: '', enabledMap: {} };
        const presetName = String(oai.preset_settings_openai || '');
        const pmap = {};
        for (const p of (oai.prompts || [])) {
            if (p && p.identifier) pmap[p.identifier] = p;
        }
        const { order } = resolveActivePromptOrder(oai);
        const enabledMap = {};
        for (const item of order) {
            if (item && item.enabled && pmap[item.identifier] && !pmap[item.identifier].marker) {
                enabledMap[item.identifier] = pmap[item.identifier].name || item.identifier;
            }
        }
        return { presetName, enabledMap };
    }

    function computeLastMsgHash(messages) {
        if (!Array.isArray(messages) || !messages.length) return '';
        const last = messages[messages.length - 1];
        return fnv1aHash(`${last?.role || ''}:${extractContentText(last?.content).slice(0, 80)}`);
    }

    function buildRequestSnapshot(data) {
        const messages = Array.isArray(data?.messages) ? data.messages : [];
        const model = String(data?.model || getActiveModelName() || '');
        const source = String(data?.chat_completion_source || getCtx()?.chatCompletionSettings?.chat_completion_source || '');
        const reqType = String(data?.type || 'normal').toLowerCase();
        const hasJsonSchema = Boolean(data?.json_schema || data?.response_format);
        const isMainType = !hasJsonSchema && (
            reqType === 'normal' ||
            reqType === 'swipe' ||
            reqType === 'regenerate' ||
            reqType === 'continue' ||
            reqType === 'group_chat' ||
            reqType === ''
        );

        // Collect leading system messages (mirrors convertGooglePrompt when use_sysprompt=true)
        const sysParts = [];
        let firstNonSysIdx = 0;
        for (let i = 0; i < messages.length; i++) {
            const msg = messages[i];
            if (msg && msg.role === 'system') {
                sysParts.push(extractContentText(msg.content));
                firstNonSysIdx = i + 1;
            } else {
                break;
            }
        }
        const sysText = sysParts.join('\n\n');
        const c0Msg = messages[firstNonSysIdx];
        const c0Text = c0Msg ? extractContentText(c0Msg.content) : '';
        const chatMsgCount = Math.max(0, messages.length - firstNonSysIdx);
        const chatMsgs = [];
        let chatBodyChars = 0;
        let tailSysChars = 0;
        for (let i = firstNonSysIdx; i < messages.length; i++) {
            const m = messages[i];
            const txt = m ? extractContentText(m.content) : '';
            chatBodyChars += txt.length;
            chatMsgs.push({
                role: String(m?.role || 'unknown'),
                len: txt.length,
                hash: fnv1aHash(txt),
                preview: txt.slice(0, 60).replace(/\s+/g, ' '),
            });
        }
        // Estimate trailing post-chatHistory rules (trailing system messages or final instruction tail)
        for (let i = chatMsgs.length - 1; i >= 0; i--) {
            if (chatMsgs[i].role === 'system') tailSysChars += chatMsgs[i].len;
            else if (i === chatMsgs.length - 1 && chatMsgs[i].role === 'user' && chatMsgs[i].len > 200) {
                tailSysChars += chatMsgs[i].len;
            } else {
                break;
            }
        }

        const { presetName, enabledMap } = snapshotActivePresetState();
        const chatKey = getCurrentChatKey();
        const liveChat = getCtx()?.chat;
        const chatLenAtStart = Array.isArray(liveChat) ? liveChat.length : 0;
        const lastIsUserAtStart = Boolean(chatLenAtStart > 0 && liveChat[chatLenAtStart - 1]?.is_user);

        return {
            ts: Date.now(),
            chatKey,
            model,
            source,
            reqType,
            isMainType,
            presetName,
            enabledMap,
            sysText,
            sysLen: sysText.length,
            chatBodyChars,
            tailSysChars,
            sysHash: fnv1aHash(sysText),
            c0Text: c0Text.slice(0, 600),
            c0Hash: fnv1aHash(c0Text),
            chatMsgs,
            chatMsgCount,
            totalMsgCount: messages.length,
            lastMsgHash: computeLastMsgHash(messages),
            stream: Boolean(data?.stream),
            okLockMode: 'off',
            chatLenAtStart,
            lastIsUserAtStart,
        };
    }

    function findChatMidDiff(prevMsgs, currMsgs) {
        if (!Array.isArray(prevMsgs) || !Array.isArray(currMsgs)) return null;
        const checkLim = Math.min(Math.max(0, prevMsgs.length - 1), currMsgs.length);
        for (let i = 0; i < checkLim; i++) {
            const a = prevMsgs[i];
            const b = currMsgs[i];
            if (!a || !b) continue;
            if (a.role !== b.role || a.hash !== b.hash) {
                return { index: i, prev: a, curr: b };
            }
        }
        return null;
    }

    // Non-destructive tail injection of Gemini 4 2-token "OK" lock (multimodal-safe, skips quiet/json_schema/non-G4)
    function injectAutoOkLock(data, settings, isMainType) {
        if (!settings.autoOkLock) return 'off';
        if (!isMainType) return 'skipped_side_call';
        const messages = data?.messages;
        if (!Array.isArray(messages) || !messages.length) return 'off';
        const model = String(data?.model || getActiveModelName() || '');
        if (!isGemini4ThinkingModel(model)) return 'not_gemini4';

        // Check if active preset already has an OK lock anywhere in the request
        for (const msg of messages) {
            const txt = extractContentText(msg?.content);
            if (txt && OK_LOCK_REGEX.test(txt)) {
                return 'preset_builtin';
            }
        }

        // Attach to the VERY LAST non-assistant message (supports both string and multimodal array content!)
        let targetIdx = -1;
        for (let i = messages.length - 1; i >= 0; i--) {
            if (messages[i] && messages[i].role !== 'assistant' && messages[i].content != null) {
                targetIdx = i;
                break;
            }
        }
        if (targetIdx < 0) return 'skipped';

        const target = messages[targetIdx];
        if (typeof target.content === 'string') {
            messages[targetIdx] = { ...target, content: target.content + OK_LOCK_TEXT };
            return 'auto_injected';
        }
        if (Array.isArray(target.content)) {
            const clonedParts = target.content.map(p => (p && typeof p === 'object' ? { ...p } : p));
            clonedParts.push({ type: 'text', text: OK_LOCK_TEXT });
            messages[targetIdx] = { ...target, content: clonedParts };
            return 'auto_injected';
        }
        return 'skipped';
    }

    function findFirstDiff(a, b) {
        const lim = Math.min(a.length, b.length);
        let i = 0;
        while (i < lim && a.charCodeAt(i) === b.charCodeAt(i)) i++;
        if (i === lim && a.length === b.length) return null;
        const start = Math.max(0, i - 20);
        return {
            offset: i,
            prevSnippet: a.slice(start, i + 45).replace(/\s+/g, ' '),
            currSnippet: b.slice(start, i + 45).replace(/\s+/g, ' '),
        };
    }

    function diagnoseCacheResult(currSnap, prevSnap, usage, pricing, settings) {
        const { promptTokens, cachedTokens, thoughtsTokens } = usage;
        const hitPct = promptTokens > 0 ? (cachedTokens / promptTokens) * 100 : 0;
        const gapSec = prevSnap ? Math.max(0, Math.round((currSnap.ts - prevSnap.ts) / 1000)) : null;

        const alerts = [];
        const isReasoningModel = isExplicitReasoningModel(currSnap.model);
        const canOfferOkLock = isGemini4ThinkingModel(currSnap.model) && thoughtsTokens > Number(settings.thoughtsWarnThreshold || 150) && !settings.autoOkLock;
        if (!isReasoningModel && thoughtsTokens > Number(settings.thoughtsWarnThreshold || 150)) {
            if (settings.hideMoneyMode) {
                alerts.push(`🔴 隐藏思考偷跑 ${thoughtsTokens} tok（拖慢首字速度，建议开启 OK 思考锁）`);
            } else {
                const extraRmb = ((thoughtsTokens / 1e6) * pricing.outRate * settings.usdToRmb).toFixed(2);
                alerts.push(`🔴 隐藏思考偷跑 ${thoughtsTokens} tok（本楼多花约 ¥${extraRmb}，且拖慢首字速度）`);
            }
        }
        if (pricing.over200k) {
            alerts.push(settings.hideMoneyMode
                ? `🔴 总输入超过 200K 上下文阈值！建议隐藏旧楼层或精简大总结`
                : `🔴 总输入超过 200K，已触发 2 倍长上下文计费！请立刻隐藏旧楼层或精简大总结`);
        }

        // Case 1: Strong cache hit (>= 70%)
        if (hitPct >= 70) {
            if (gapSec !== null && gapSec > (settings.stats.observedMaxHitGapSec || 0)) {
                settings.stats.observedMaxHitGapSec = gapSec;
            }
            return {
                level: alerts.length ? 'mid' : 'good',
                code: 'HIT',
                shortTag: '',
                reason: `缓存健康命中 ${hitPct.toFixed(1)}%${gapSec !== null ? `（距上楼 ${fmtDuration(gapSec)}）` : ''}`,
                fixTip: '保持不改预设开关，在保活倒计时内继续聊即可持续吃满高额缓存折扣。',
                diffSnippet: '',
                diffMeta: '',
                alerts,
                canOfferOkLock,
                gapSec,
            };
        }

        // Case 2: Partial cache hit (20% ~ 69%)
        if (hitPct >= 20) {
            let reason = `部分命中 ${hitPct.toFixed(1)}%`;
            let shortTag = currSnap?.reqType === 'regenerate' ? 'Regenerate错位' : '中段变动';
            let fixTip = currSnap?.reqType === 'regenerate'
                ? '检测到本楼点了 Regenerate（删楼重新生成），极易导致深度注入或楼层索引错位！重刷请改用消息气泡右下角的滑块（Swipe >）切换。'
                : '常见于记忆插件深度注入偏移（重刷建议用气泡滑块代替 Regenerate）、刚总结/隐藏楼层或世界书中段插入；可复制诊断包排查。';
            let diffSnippet = '';
            let diffMeta = '';
            if (prevSnap && currSnap.sysHash === prevSnap.sysHash) {
                const midDiff = findChatMidDiff(prevSnap.chatMsgs, currSnap.chatMsgs);
                if (currSnap.c0Hash !== prevSnap.c0Hash) {
                    shortTag = '历史开头变动';
                    reason = `前置预设命中，但聊天记录开头变动（大概率刚更新/精简了大总结或隐藏了旧楼层）`;
                    diffMeta = `chat[0] hash changed (${prevSnap.c0Hash} -> ${currSnap.c0Hash})`;
                } else if (midDiff) {
                    shortTag = `第${midDiff.index + 1}条中段位移`;
                    reason = `前置预设命中 ${hitPct.toFixed(1)}%，但对话第 ${midDiff.index + 1} 条（role=${midDiff.curr.role}，${midDiff.curr.len}字）发生位移或变动`;
                    diffMeta = `chat[${midDiff.index}] changed: (${midDiff.prev.role}, ${midDiff.prev.len}c, ${midDiff.prev.hash}) -> (${midDiff.curr.role}, ${midDiff.curr.len}c, ${midDiff.curr.hash})`;
                    diffSnippet = `旧[${midDiff.index + 1}] (${midDiff.prev.role}, ${midDiff.prev.len}字): ${midDiff.prev.preview}...\n新[${midDiff.index + 1}] (${midDiff.curr.role}, ${midDiff.curr.len}字): ${midDiff.curr.preview}...`;
                } else {
                    reason = `前置预设命中 ${hitPct.toFixed(1)}%，中后段上下文重新计算（可能是闲置过久历史段被回收，或中段有注入偏移）`;
                }
            } else if (prevSnap) {
                const diff = findFirstDiff(prevSnap.sysText || '', currSnap.sysText || '');
                reason = diff
                    ? `部分命中 ${hitPct.toFixed(1)}%（系统前缀第 ${diff.offset.toLocaleString()} 字起变动）`
                    : `部分命中 ${hitPct.toFixed(1)}%（提示词中段出现变动）`;
                if (diff) {
                    diffMeta = `systemInstruction first diff at char ${diff.offset}`;
                    diffSnippet = `旧: ...${diff.prevSnippet}...\n新: ...${diff.currSnippet}...`;
                }
            }
            return {
                level: alerts.length ? 'bad' : 'mid',
                code: 'PARTIAL',
                shortTag,
                reason,
                fixTip,
                diffSnippet,
                diffMeta,
                alerts,
                canOfferOkLock,
                gapSec,
            };
        }

        // Case 3: Cache miss (< 20%, usually 0%)
        if (promptTokens < 4096) {
            return {
                level: 'mid',
                code: 'BELOW_MIN',
                shortTag: '低于门槛',
                reason: `总输入 ${promptTokens} tok 低于模型最低缓存门槛（约 4,096 tok），暂不触发缓存`,
                fixTip: '等聊天长度超过 4K token 后会自动触发缓存。',
                diffSnippet: '',
                diffMeta: '',
                alerts,
                canOfferOkLock,
                gapSec,
            };
        }

        if (!prevSnap) {
            return {
                level: alerts.length ? 'bad' : 'mid',
                code: 'COLD_START',
                shortTag: '第1楼暖机',
                reason: `新会话/刷新后第 1 楼（暖机写入缓存轮）`,
                fixTip: '首楼 0% 属正常暖机；不要改预设开关，下一楼起直接享受缓存折扣！',
                diffSnippet: '',
                diffMeta: '',
                alerts,
                canOfferOkLock,
                gapSec,
            };
        }

        if (currSnap.presetName && prevSnap.presetName && currSnap.presetName !== prevSnap.presetName) {
            return {
                level: 'bad',
                code: 'PRESET_SWITCHED',
                shortTag: '切换了预设',
                reason: `切换了预设：「${prevSnap.presetName}」→「${currSnap.presetName}」，前缀整体重算`,
                fixTip: '切预设后的第 1 楼会重写缓存，稳住这套预设不改，下楼起即恢复命中。',
                diffSnippet: '',
                diffMeta: `preset switched`,
                alerts,
                canOfferOkLock,
                gapSec,
            };
        }

        const prevIds = prevSnap.enabledMap || {};
        const currIds = currSnap.enabledMap || {};
        const turnedOn = [];
        const turnedOff = [];
        for (const [id, name] of Object.entries(currIds)) {
            if (!prevIds[id]) turnedOn.push(name);
        }
        for (const [id, name] of Object.entries(prevIds)) {
            if (!currIds[id]) turnedOff.push(name);
        }
        if (turnedOn.length || turnedOff.length) {
            const parts = [];
            if (turnedOn.length) parts.push(`开启了「${turnedOn.slice(0, 3).join(' / ')}」${turnedOn.length > 3 ? `等${turnedOn.length}项` : ''}`);
            if (turnedOff.length) parts.push(`关闭了「${turnedOff.slice(0, 3).join(' / ')}」${turnedOff.length > 3 ? `等${turnedOff.length}项` : ''}`);
            const firstName = turnedOn[0] || turnedOff[0] || '预设开关';
            return {
                level: 'bad',
                code: 'PRESET_TOGGLE',
                shortTag: `动了「${firstName.slice(0, 10)}」`,
                reason: `预设开关变动：${parts.join('，')} → 前缀变化导致整段缓存重写`,
                fixTip: '聊途中尽量别临时开关预设条目！常用功能常驻前置区吃缓存折扣，远比来回开关便宜。',
                diffSnippet: '',
                diffMeta: `toggled: +${turnedOn.length}/-${turnedOff.length}`,
                alerts,
                canOfferOkLock,
                gapSec,
            };
        }

        if (currSnap.sysHash !== prevSnap.sysHash) {
            const diff = findFirstDiff(prevSnap.sysText || '', currSnap.sysText || '');
            const lenDelta = (currSnap.sysLen || 0) - (prevSnap.sysLen || 0);
            const deltaStr = lenDelta !== 0 ? `（长度${lenDelta > 0 ? '+' : ''}${lenDelta}字）` : '';
            const hint = diff
                ? `前缀第 ${diff.offset.toLocaleString()} 字发生变动${deltaStr}，导致整段缓存失效重写`
                : `系统前缀文本变化${deltaStr}（可能是前置关键词世界书进退场、动态宏或编辑了角色卡/预设）`;
            return {
                level: 'bad',
                code: 'SYS_DIFF',
                shortTag: diff ? `前缀第${diff.offset}字变动` : '前缀文本变动',
                reason: hint,
                fixTip: '预设开关未动却在中段增删字数，极常见于世界书「🟢绿灯关键词词条」插在角色定义前/后随对话反复进退场！词条少建议改「🔵蓝灯永久常驻」，词条多请改 @D 2~4 靠后注入（注意：大量词条全改蓝灯常驻会增加每楼基础输入费用）。',
                diffSnippet: diff ? `旧: ...${diff.prevSnippet}...\n新: ...${diff.currSnippet}...` : '',
                diffMeta: diff ? `systemInstruction first diff at char ${diff.offset} (len ${prevSnap.sysLen} -> ${currSnap.sysLen})` : '',
                alerts,
                canOfferOkLock,
                gapSec,
            };
        }

        if (currSnap.c0Hash !== prevSnap.c0Hash) {
            const delta = currSnap.chatMsgCount - prevSnap.chatMsgCount;
            const detail = delta > 6
                ? `可见楼层突增 +${delta} 条（疑似取消隐藏了旧楼层）`
                : `首条可见历史变动（疑似触发上下文滑窗裁剪或刚完成大总结）`;
            return {
                level: 'bad',
                code: 'CHAT_HEAD_SHIFT',
                shortTag: delta > 6 ? '楼层取消隐藏' : '滑窗/总结变动',
                reason: `聊天记录开头变动：${detail}`,
                fixTip: '若触发滑窗（每楼都在掉头），请及时做一次大总结并隐藏旧楼层，避免楼楼 0% 缓存！',
                diffSnippet: '',
                diffMeta: `c0 changed (${prevSnap.c0Hash} -> ${currSnap.c0Hash}), msgs ${prevSnap.chatMsgCount} -> ${currSnap.chatMsgCount}`,
                alerts,
                canOfferOkLock,
                gapSec,
            };
        }

        if (currSnap.reqType === 'regenerate') {
            return {
                level: 'bad',
                code: 'REGENERATE_SHIFT',
                shortTag: '点了Regenerate',
                reason: '使用了 Regenerate（删楼重新生成），导致楼层深度或上下文索引错位引发缓存失效',
                fixTip: '重刷回复请尽量少用菜单里的 Regenerate，改用消息气泡右下角的滑块（Swipe >）原位切换！',
                diffSnippet: '',
                diffMeta: `reqType=regenerate`,
                alerts,
                canOfferOkLock,
                gapSec,
            };
        }

        const estTtl = pricing.defaultTtlSec || 480;
        if (gapSec !== null && gapSec >= estTtl - 60) {
            if (!settings.stats.observedMinTimeoutMissGapSec || gapSec < settings.stats.observedMinTimeoutMissGapSec) {
                settings.stats.observedMinTimeoutMissGapSec = gapSec;
            }
            return {
                level: 'mid',
                code: 'IDLE_TIMEOUT',
                shortTag: `闲置${Math.round(gapSec / 60)}分超时`,
                reason: `闲置超时淘汰：前缀 100% 一致，但距上楼已过 ${fmtDuration(gapSec)}（超过约 ${Math.round(estTtl / 60)} 分钟保活窗口）`,
                fixTip: '属于服务端正常回收；紧接着继续发下一楼就会立刻重新命中 85%+！',
                diffSnippet: '',
                diffMeta: `idle timeout ${gapSec}s`,
                alerts,
                canOfferOkLock,
                gapSec,
            };
        }

        return {
            level: 'mid',
            code: 'SERVER_SHARD_MISS',
            shortTag: '冷分片未命中',
            reason: `服务端分片偶发未命中：前缀 100% 一致且仅隔 ${fmtDuration(gapSec || 0)}（隐式缓存路由到冷机器所致）`,
            fixTip: '建议保持网络环境稳定，并在酒馆 config.yaml 开启 enableKeepAlive: true。',
            diffSnippet: '',
            diffMeta: `identical prefix, gap ${gapSec || 0}s`,
            alerts,
            canOfferOkLock,
            gapSec,
        };
    }

    function extractUsageFromObj(obj, acc) {
        if (!obj || typeof obj !== 'object') return;
        // 1. Google Gemini usageMetadata (candidatesTokenCount and thoughtsTokenCount are mutually exclusive!)
        if (obj.usageMetadata && typeof obj.usageMetadata === 'object') {
            const u = obj.usageMetadata;
            acc.provider = 'gemini';
            acc.reasoningIncludedInOutput = false;
            if (typeof u.promptTokenCount === 'number' && (u.promptTokenCount > 0 || acc.promptTokens === 0)) acc.promptTokens = u.promptTokenCount;
            if (typeof u.cachedContentTokenCount === 'number' && (u.cachedContentTokenCount > 0 || acc.cachedTokens === 0)) acc.cachedTokens = u.cachedContentTokenCount;
            const cacheWrite = u.cacheWriteTokenCount ?? u.cachedContentWriteTokenCount ?? u.cacheCreationInputTokens ?? null;
            if (typeof cacheWrite === 'number' && (cacheWrite > 0 || acc.cacheCreateTokens === 0)) acc.cacheCreateTokens = cacheWrite;
            if (typeof u.thoughtsTokenCount === 'number' && (u.thoughtsTokenCount > 0 || acc.thoughtsTokens === 0)) acc.thoughtsTokens = u.thoughtsTokenCount;
            if (typeof u.candidatesTokenCount === 'number' && (u.candidatesTokenCount > 0 || acc.outputTokens === 0)) acc.outputTokens = u.candidatesTokenCount;
            if (obj.modelVersion) acc.model = obj.modelVersion;
        }
        // 2. Anthropic Claude streaming & non-streaming
        if (obj.type === 'message_start' && obj.message?.usage) {
            const u = obj.message.usage;
            acc.provider = 'claude';
            acc.reasoningIncludedInOutput = false;
            const baseIn = Number(u.input_tokens || 0);
            const cacheRead = Number(u.cache_read_input_tokens || 0);
            const cacheCreate = Number(u.cache_creation_input_tokens || 0);
            acc.promptTokens = baseIn + cacheRead + cacheCreate;
            acc.cachedTokens = cacheRead;
            acc.cacheCreateTokens = cacheCreate;
            if (obj.message.model) acc.model = obj.message.model;
        }
        if (obj.type === 'message_delta' && obj.usage) {
            acc.provider = 'claude';
            if (typeof obj.usage.output_tokens === 'number' && (obj.usage.output_tokens > 0 || acc.outputTokens === 0)) {
                acc.outputTokens = obj.usage.output_tokens;
            }
        }
        // 3. OpenAI / DeepSeek / OpenRouter / Claude non-streaming `usage`
        if (obj.usage && typeof obj.usage === 'object' && obj.type !== 'message_delta') {
            const u = obj.usage;
            if (typeof u.input_tokens === 'number' && !u.prompt_tokens) {
                acc.provider = 'claude';
                acc.reasoningIncludedInOutput = false;
                const cacheRead = Number(u.cache_read_input_tokens || 0);
                const cacheCreate = Number(u.cache_creation_input_tokens || 0);
                acc.promptTokens = Number(u.input_tokens || 0) + cacheRead + cacheCreate;
                acc.cachedTokens = cacheRead;
                acc.cacheCreateTokens = cacheCreate;
                if (typeof u.output_tokens === 'number') acc.outputTokens = u.output_tokens;
            } else {
                if (!acc.provider) acc.provider = 'openai';
                // OpenAI & DeepSeek completion_tokens ALREADY includes reasoning_tokens!
                acc.reasoningIncludedInOutput = true;
                if (typeof u.prompt_tokens === 'number' && (u.prompt_tokens > 0 || acc.promptTokens === 0)) acc.promptTokens = u.prompt_tokens;
                if (typeof u.completion_tokens === 'number' && (u.completion_tokens > 0 || acc.outputTokens === 0)) acc.outputTokens = u.completion_tokens;
                const cached =
                    u.prompt_tokens_details?.cached_tokens ??
                    u.prompt_cache_hit_tokens ??
                    u.cached_tokens ??
                    null;
                if (typeof cached === 'number' && (cached > 0 || acc.cachedTokens === 0)) acc.cachedTokens = cached;
                const reas =
                    u.completion_tokens_details?.reasoning_tokens ??
                    u.reasoning_tokens ??
                    null;
                if (typeof reas === 'number' && (reas > 0 || acc.thoughtsTokens === 0)) acc.thoughtsTokens = reas;
            }
            if (obj.model) acc.model = obj.model;
        }
    }

    function inspectStreamChunk(obj, acc, streamMeta, t0) {
        if (!obj || typeof obj !== 'object') return;
        // 1. Gemini candidates & promptFeedback
        const cand = obj.candidates?.[0];
        const parts = cand?.content?.parts;
        if (Array.isArray(parts)) {
            for (const p of parts) {
                if (!p || typeof p.text !== 'string') continue;
                if (p.thought) {
                    streamMeta.thoughtText += p.text;
                } else if (p.text.length > 0) {
                    streamMeta.visibleText += p.text;
                }
            }
        }
        if (cand?.finishReason && cand.finishReason !== 'FINISH_REASON_UNSPECIFIED') {
            streamMeta.finishReason = String(cand.finishReason);
        }
        if (obj.promptFeedback?.blockReason) {
            streamMeta.blockReason = String(obj.promptFeedback.blockReason);
        }

        // 2. OpenAI / DeepSeek / OpenRouter delta
        const choice = obj.choices?.[0];
        if (choice) {
            const d = choice.delta || choice.message;
            if (typeof d?.content === 'string' && d.content.length > 0) {
                streamMeta.visibleText += d.content;
            }
            const rDelta = d?.reasoning_content ?? d?.reasoning ?? '';
            if (typeof rDelta === 'string' && rDelta.length > 0) {
                streamMeta.thoughtText += rDelta;
            }
            if (choice.finish_reason) {
                streamMeta.finishReason = String(choice.finish_reason);
            }
        }

        // 3. Anthropic Claude delta
        if (obj.type === 'content_block_delta') {
            if (obj.delta?.type === 'text_delta' && typeof obj.delta.text === 'string') {
                streamMeta.visibleText += obj.delta.text;
            } else if (obj.delta?.type === 'thinking_delta' && typeof obj.delta.thinking === 'string') {
                streamMeta.thoughtText += obj.delta.thinking;
            }
        }
        if (obj.type === 'message_delta' && obj.delta?.stop_reason) {
            streamMeta.finishReason = String(obj.delta.stop_reason);
        }

        if (!acc.ttftMs && streamMeta.visibleText.length > 0) {
            acc.ttftMs = Math.round(performance.now() - t0);
        }
        extractUsageFromObj(obj, acc);
    }

    function classifyTruncation(streamMeta, wasAborted, streamErrored, isEstimated) {
        const fr = String(streamMeta.finishReason || '').toUpperCase();
        const br = String(streamMeta.blockReason || '').toUpperCase();
        const estSuffix = isEstimated ? '(估算)' : '';

        if (br || /^(SAFETY|PROHIBITED_CONTENT|BLOCKLIST|SPII|IMAGE_SAFETY|RECITATION|CONTENT_FILTER)$/.test(fr)) {
            const code = br || fr;
            return {
                type: 'blocked',
                tag: `🛡️拦截仍计费${estSuffix}`,
                note: `本楼触发接口拦截/截断（${code}），已消耗的输入与思考 Token 仍正常计费${isEstimated ? '（未回传末帧 usage，按字数估算）' : ''}。`,
            };
        }
        if (/^(MAX_TOKENS|LENGTH)$/.test(fr)) {
            return {
                type: 'max_tokens',
                tag: `✂️截断计费${estSuffix}`,
                note: `本楼因达到最大回复长度（${fr}）被截断，已产生部分仍正常计费${isEstimated ? '（未回传末帧 usage，按字数估算）' : ''}。`,
            };
        }
        if (wasAborted) {
            return {
                type: 'aborted',
                tag: `⏹️停止计费${estSuffix}`,
                note: `本楼已手动停止生成，已发送输入与已生成片段仍产生费用${isEstimated ? '（接口中断未回传 usage，按实际已收字数估算）' : ''}。`,
            };
        }
        if (streamErrored || (fr && !/^(STOP|END_TURN|STOP_SEQUENCE|TOOL_CALLS|FUNCTION_CALL|TOOL_USE)$/.test(fr))) {
            return {
                type: 'stream_cut',
                tag: `⚡中断计费${estSuffix}`,
                note: `本楼响应中途截断/异常结束${fr ? `（${fr}）` : ''}，已跑出的 Token 仍计费${isEstimated ? '（未收到末帧 usage，按已收字数估算）' : ''}。`,
            };
        }
        return null;
    }

    async function consumeClonedResponse(clonedRes, reqSnap, startedAt, abortSignal) {
        let reader = null;
        let wasAborted = Boolean(abortSignal?.aborted);
        let streamErrored = false;
        const onAbort = () => {
            wasAborted = true;
            // Allow already-queued tee chunks (e.g. final cumulative usageMetadata) to drain before cancelling
            setTimeout(() => {
                try { reader?.cancel(); } catch {}
            }, 80);
        };
        if (abortSignal && !abortSignal.aborted) {
            abortSignal.addEventListener('abort', onAbort, { once: true });
        }

        const t0 = typeof startedAt === 'number' ? startedAt : performance.now();
        const contentType = String(clonedRes.headers.get('content-type') || '').toLowerCase();
        const acc = {
            provider: '',
            model: reqSnap?.model || '',
            promptTokens: 0,
            cachedTokens: 0,
            cacheCreateTokens: 0,
            thoughtsTokens: 0,
            outputTokens: 0,
            reasoningIncludedInOutput: false,
            ttftMs: 0,
            totalMs: 0,
            isEstimated: false,
            truncInfo: null,
        };
        const streamMeta = {
            visibleText: '',
            thoughtText: '',
            finishReason: '',
            blockReason: '',
        };
        let firstAnyChunkMs = 0;
        let buf = '';

        const parseSseLine = (rawLine) => {
            const line = rawLine.trim();
            if (!line.startsWith('data:')) return;
            const payload = line.slice(5).trim();
            if (!payload || payload === '[DONE]') return;
            try {
                const parsed = JSON.parse(payload);
                inspectStreamChunk(parsed, acc, streamMeta, t0);
            } catch {}
        };

        try {
            if (contentType.includes('text/event-stream') && clonedRes.body) {
                reader = clonedRes.body.getReader();
                const decoder = new TextDecoder('utf-8');
                try {
                    while (true) {
                        const { value, done } = await reader.read();
                        if (done) {
                            buf += decoder.decode();
                            break;
                        }
                        if (!firstAnyChunkMs) firstAnyChunkMs = Math.round(performance.now() - t0);
                        buf += decoder.decode(value, { stream: true });
                        const lines = buf.split('\n');
                        buf = lines.pop() || '';
                        for (const rawLine of lines) {
                            parseSseLine(rawLine);
                        }
                    }
                } catch (readErr) {
                    if (abortSignal?.aborted || readErr?.name === 'AbortError') {
                        wasAborted = true;
                    } else {
                        streamErrored = true;
                    }
                    pushDebugLog('stream_cut', `aborted=${wasAborted} err=${readErr?.message || String(readErr)}`);
                }
                // Always flush any trailing unterminated SSE line (common when truncated or cut off!)
                if (buf.trim()) {
                    for (const remLine of buf.split('\n')) {
                        parseSseLine(remLine);
                    }
                    buf = '';
                }
                acc.totalMs = Math.round(performance.now() - t0);
                if (!acc.ttftMs) acc.ttftMs = firstAnyChunkMs || acc.totalMs;
            } else {
                try {
                    const txt = await clonedRes.text();
                    acc.totalMs = Math.round(performance.now() - t0);
                    acc.ttftMs = acc.totalMs;
                    let parsedDirect = false;
                    try {
                        inspectStreamChunk(JSON.parse(txt), acc, streamMeta, t0);
                        parsedDirect = true;
                    } catch {}
                    if (!parsedDirect && txt.includes('data:')) {
                        for (const rawLine of txt.split('\n')) {
                            parseSseLine(rawLine);
                        }
                    }
                } catch (txtErr) {
                    if (abortSignal?.aborted || txtErr?.name === 'AbortError') wasAborted = true;
                    else streamErrored = true;
                }
            }

            // Fill partial output/thoughts if server sent early promptTokens (e.g. Gemini early chunk) but cut off before final output count
            if (acc.promptTokens > 0) {
                if (acc.outputTokens <= 0 && streamMeta.visibleText.length > 0) {
                    acc.outputTokens = estimateTokensFromText(streamMeta.visibleText);
                    acc.reasoningIncludedInOutput = false;
                    acc.isEstimated = true;
                }
                if (acc.thoughtsTokens <= 0 && streamMeta.thoughtText.length > 0) {
                    acc.thoughtsTokens = estimateTokensFromText(streamMeta.thoughtText);
                    acc.isEstimated = true;
                }
            } else if (
                acc.outputTokens <= 0 &&
                (streamMeta.visibleText.length > 0 ||
                 streamMeta.thoughtText.length > 0 ||
                 streamMeta.finishReason ||
                 streamMeta.blockReason ||
                 (wasAborted && firstAnyChunkMs > 0))
            ) {
                // Relay/stream cut off before sending any usage frame, yet tokens were demonstrably consumed!
                const estSys = reqSnap?.sysText
                    ? estimateTokensFromText(reqSnap.sysText)
                    : Math.round((reqSnap?.sysLen || 0) * 0.72);
                const estChat = Math.round((reqSnap?.chatBodyChars || 0) * 0.72);
                acc.promptTokens = Math.max(1, estSys + estChat);
                acc.outputTokens = estimateTokensFromText(streamMeta.visibleText);
                acc.thoughtsTokens = estimateTokensFromText(streamMeta.thoughtText);
                acc.isEstimated = true;
                pushDebugLog('usage_estimated', `in~=${acc.promptTokens} out~=${acc.outputTokens} think~=${acc.thoughtsTokens} fr=${streamMeta.finishReason || '-'}`);
            }

            acc.truncInfo = classifyTruncation(streamMeta, wasAborted, streamErrored, acc.isEstimated);

            if (acc.promptTokens <= 0 && acc.outputTokens <= 0) {
                pushDebugLog('usage_missing', `ct=${contentType || 'none'} main=${Boolean(reqSnap?.isMainType)} model=${acc.model || '?'} (响应未含usage字段)`);
                if (reqSnap?.isMainType && !wasAborted) {
                    runtime.noUsageStreak += 1;
                    updateDashboardUI();
                }
                return;
            }

            runtime.noUsageStreak = 0;
            pushDebugLog('usage_ok', `provider=${acc.provider || '?'} model=${acc.model || '?'} in=${acc.promptTokens} cached=${acc.cachedTokens} out=${acc.outputTokens} think=${acc.thoughtsTokens} est=${acc.isEstimated} trunc=${acc.truncInfo?.type || 'no'} main=${Boolean(reqSnap?.isMainType)}`);
            finalizeUsageRecord(acc, reqSnap);
        } catch (err) {
            pushDebugLog('stream_err', err?.message || String(err));
            console.debug('[ST-CacheRadar] stream inspect skipped:', err);
        } finally {
            if (abortSignal) abortSignal.removeEventListener('abort', onAbort);
        }
    }

    function computeBillableTokens(rec) {
        const promptTokens = Number(rec.promptTokens || 0);
        const cachedTokens = Number(rec.cachedTokens || 0);
        const cacheCreateTokens = Number(rec.cacheCreateTokens || 0);
        const uncachedTokens = Math.max(0, promptTokens - cachedTokens - cacheCreateTokens);
        const thoughtsTokens = Number(rec.thoughtsTokens || 0);
        const rawOutput = Number(rec.outputTokens || 0);
        const visibleOutputTokens = rec.reasoningIncludedInOutput
            ? Math.max(0, rawOutput - thoughtsTokens)
            : rawOutput;
        return { promptTokens, cachedTokens, cacheCreateTokens, uncachedTokens, visibleOutputTokens, thoughtsTokens };
    }

    function makeSlimRecord(rec) {
        return {
            ts: rec.ts,
            model: rec.model,
            source: rec.source || '',
            provider: rec.provider,
            promptTokens: rec.promptTokens,
            cachedTokens: rec.cachedTokens,
            cacheCreateTokens: rec.cacheCreateTokens || 0,
            uncachedTokens: rec.uncachedTokens,
            thoughtsTokens: rec.thoughtsTokens,
            outputTokens: rec.outputTokens,
            reasoningIncludedInOutput: Boolean(rec.reasoningIncludedInOutput),
            hitPct: rec.hitPct,
            usd: rec.usd,
            savedUsd: rec.savedUsd,
            over200k: rec.over200k,
            sysHash: rec.sysHash,
            okLockMode: rec.okLockMode,
            reqType: rec.reqType || 'normal',
            ttftMs: rec.ttftMs || 0,
            totalMs: rec.totalMs || 0,
            isEstimated: Boolean(rec.isEstimated),
            truncInfo: rec.truncInfo || null,
            isMainChatCall: Boolean(rec.isMainChatCall),
            diagMeta: rec.diagMeta,
            diag: {
                level: rec.diag?.level || 'mid',
                code: rec.diag?.code || 'UNKNOWN',
                shortTag: rec.diag?.shortTag || '',
                reason: rec.diag?.reason || '',
                diffMeta: rec.diag?.diffMeta || '',
                alerts: rec.diag?.alerts || [],
                canOfferOkLock: Boolean(rec.diag?.canOfferOkLock),
                gapSec: rec.diag?.gapSec ?? null,
            },
        };
    }

    function finalizeUsageRecord(acc, reqSnap) {
        const settings = getSettings();
        if (!settings.enabled) return;

        const now = Date.now();
        const model = acc.model || reqSnap?.model || getActiveModelName() || 'unknown';
        const src = reqSnap?.source || getActiveSourceName();
        if (!shouldMonitorModel(model, src, settings)) {
            pushDebugLog('skip_model', `geminiOnlyMode active, skipped model=${model} src=${src}`);
            return;
        }

        const pricing = getPricing(model, acc.promptTokens, settings, src);
        const bt = computeBillableTokens(acc);
        const hitPct = bt.promptTokens > 0 ? (bt.cachedTokens / bt.promptTokens) * 100 : 0;

        // Claude cache creation is ~1.25x input rate; OpenAI/DeepSeek reasoning already deducted from visibleOutputTokens
        const usd = (
            bt.uncachedTokens * pricing.inRate +
            bt.cacheCreateTokens * pricing.inRate * 1.25 +
            bt.cachedTokens * pricing.cacheRate +
            (bt.visibleOutputTokens + bt.thoughtsTokens) * pricing.outRate
        ) / 1e6;
        const fullInputUsd = (
            bt.promptTokens * pricing.inRate +
            (bt.visibleOutputTokens + bt.thoughtsTokens) * pricing.outRate
        ) / 1e6;
        const savedUsd = Math.max(0, fullInputUsd - usd);

        const snap = reqSnap || {
            ts: now,
            chatKey: getCurrentChatKey(),
            model,
            reqType: 'side',
            isMainType: false,
            presetName: getCtx()?.chatCompletionSettings?.preset_settings_openai || '',
            enabledMap: {},
            sysText: '',
            sysLen: 0,
            sysHash: '',
            c0Hash: '',
            chatMsgs: [],
            chatMsgCount: 0,
            okLockMode: 'off',
        };
        const scopeKey = `${snap.chatKey}::${model}`;
        const prevSnap = runtime.lastSnapshotByScope.get(scopeKey) || null;

        const isMainChatCall = Boolean(snap.isMainType && (snap.sysLen > 0 || snap.chatMsgCount > 0));
        const diag = isMainChatCall
            ? diagnoseCacheResult(snap, prevSnap, acc, pricing, settings)
            : {
                level: 'mid',
                code: 'SIDE_CALL',
                shortTag: '后台调用',
                reason: `后台插件/总结/静默调用（类型：${snap.reqType || 'side'}，模型：${model}）`,
                fixTip: '',
                diffSnippet: '',
                diffMeta: '',
                alerts: [],
                canOfferOkLock: false,
                gapSec: null,
            };

        if (isMainChatCall) {
            runtime.lastSnapshotByScope.set(scopeKey, snap);
            runtime.lastTurnFinishedAt = now;
            runtime.lastTurnModel = model;
            runtime.lastTurnTtlSec = pricing.defaultTtlSec;
        }

        const record = {
            ts: now,
            model,
            source: src || '',
            modelLabel: pricing.label,
            provider: acc.provider || snap.source || 'api',
            promptTokens: bt.promptTokens,
            cachedTokens: bt.cachedTokens,
            cacheCreateTokens: bt.cacheCreateTokens,
            uncachedTokens: bt.uncachedTokens,
            thoughtsTokens: bt.thoughtsTokens,
            outputTokens: acc.outputTokens,
            reasoningIncludedInOutput: Boolean(acc.reasoningIncludedInOutput),
            hitPct: Number(hitPct.toFixed(1)),
            usd: Number(usd.toFixed(6)),
            savedUsd: Number(savedUsd.toFixed(6)),
            over200k: pricing.over200k,
            sysHash: snap.sysHash,
            diagMeta: {
                presetName: snap.presetName || '',
                prevSysHash: prevSnap?.sysHash || '',
                currSysHash: snap.sysHash || '',
                prevSysLen: prevSnap?.sysLen || 0,
                currSysLen: snap.sysLen || 0,
                chatBodyChars: snap.chatBodyChars || 0,
                tailSysChars: snap.tailSysChars || 0,
                prevC0Hash: prevSnap?.c0Hash || '',
                currC0Hash: snap.c0Hash || '',
                prevChatMsgCount: prevSnap?.chatMsgCount || 0,
                currChatMsgCount: snap.chatMsgCount || 0,
            },
            okLockMode: snap.okLockMode || 'off',
            reqType: snap.reqType || 'normal',
            chatLenAtStart: snap.chatLenAtStart || 0,
            lastIsUserAtStart: Boolean(snap.lastIsUserAtStart),
            ttftMs: acc.ttftMs || 0,
            totalMs: acc.totalMs || 0,
            isEstimated: Boolean(acc.isEstimated),
            truncInfo: acc.truncInfo || null,
            isMainChatCall,
            diag,
        };

        // Update persistent stats (all stored in USD so exchange-rate edits update live!)
        settings.stats.todayUsd += usd;
        settings.stats.todaySavedUsd += savedUsd;
        settings.stats.todayTurns += 1;
        if (hitPct >= 50) settings.stats.todayHitTurns += 1;
        settings.stats.totalUsd += usd;
        settings.stats.totalSavedUsd += savedUsd;
        settings.stats.totalTurns += 1;
        if (hitPct >= 50) settings.stats.totalHitTurns += 1;

        if (settings.balanceEnabled && typeof settings.balanceUsd === 'number' && Number.isFinite(settings.balanceUsd)) {
            settings.balanceUsd = Number((settings.balanceUsd - usd).toFixed(6));
            pushDebugLog('balance', `deduct=$${usd.toFixed(4)} -> remain=$${settings.balanceUsd.toFixed(4)}`);
        }

        if (isMainChatCall) {
            const tierKey = pricing.label || model || 'default';
            const snapBrief = {
                model,
                tierKey,
                source: src || '',
                usd: record.usd,
                thoughtsTokens: record.thoughtsTokens,
                hitPct: record.hitPct,
                promptTokens: record.promptTokens,
                outputTokens: record.outputTokens,
                okLockMode: record.okLockMode,
                ttftMs: record.ttftMs,
                totalMs: record.totalMs,
                ts: now,
            };
            settings.stats.baselineByModel = (settings.stats.baselineByModel && typeof settings.stats.baselineByModel === 'object')
                ? settings.stats.baselineByModel
                : {};
            settings.stats.optimizedByModel = (settings.stats.optimizedByModel && typeof settings.stats.optimizedByModel === 'object')
                ? settings.stats.optimizedByModel
                : {};

            const isBaselineCandidate = record.thoughtsTokens > Number(settings.thoughtsWarnThreshold || 150) || record.hitPct < 20;
            if (isBaselineCandidate) {
                const prevBase = settings.stats.baselineByModel[tierKey];
                const prevBaseUsd = Number(prevBase?.usd ?? 0);
                if (!prevBase || record.usd > prevBaseUsd || (record.thoughtsTokens > (prevBase.thoughtsTokens || 0) && record.thoughtsTokens > 300)) {
                    settings.stats.baselineByModel[tierKey] = snapBrief;
                }
                settings.stats.baselineTurn = snapBrief;
            }
            const isOptCandidate = (record.hitPct >= 65 && record.thoughtsTokens <= Number(settings.thoughtsWarnThreshold || 150)) ||
                (record.okLockMode === 'auto_injected' && record.thoughtsTokens <= 50);
            if (isOptCandidate) {
                const prevOpt = settings.stats.optimizedByModel[tierKey];
                const prevOptUsd = Number(prevOpt?.usd ?? Infinity);
                if (!prevOpt || record.usd <= prevOptUsd || record.hitPct > (prevOpt.hitPct || 0)) {
                    settings.stats.optimizedByModel[tierKey] = snapBrief;
                }
                settings.stats.optimizedTurn = snapBrief;
            }
        }

        const slim = makeSlimRecord(record);
        settings.history.unshift(slim);
        if (settings.history.length > 30) settings.history.length = 30;
        saveSettings();

        if (isMainChatCall) {
            runtime.lastRecord = record;
            runtime.pendingAttachRecord = record;
            // Multi-stage retries ensure first cold-start message or slow post-render scripts never miss attachment
            setTimeout(() => tryAttachPendingRecord(null, true, false), 220);
            setTimeout(() => tryAttachPendingRecord(null, true, false), 700);
            setTimeout(() => tryAttachPendingRecord(null, true, false), 1600);
            setTimeout(() => tryAttachPendingRecord(null, true, Boolean(record.truncInfo)), 2800);
        }

        updateDashboardUI();
        updateFloatingChip();

        if (settings.showAlertToast && typeof toastr !== 'undefined' && diag.alerts.length) {
            toastr.warning(diag.alerts.join('<br>'), '账单雷达', { timeOut: 7000, escapeHtml: false });
        }
    }

    function tryAttachPendingRecord(explicitMesId = null, isFallback = false, allowUserBubbleOnTrunc = false) {
        const record = runtime.pendingAttachRecord;
        if (!record) return;
        const ctx = getCtx();
        const chat = ctx?.chat;
        if (!Array.isArray(chat) || !chat.length) return;

        let idx = -1;
        if (typeof explicitMesId === 'number' && chat[explicitMesId] && !chat[explicitMesId].is_user) {
            idx = explicitMesId;
        } else {
            const tailIdx = chat.length - 1;
            const tailMsg = chat[tailIdx];
            if (!tailMsg) return;

            if (!tailMsg.is_user) {
                const isInPlace = record.reqType === 'swipe' || record.reqType === 'continue';
                // Guard against prematurely overwriting chat[0] greeting or a previous AI speaker before the new bubble exists
                if (
                    isFallback &&
                    !isInPlace &&
                    record.chatLenAtStart > 0 &&
                    chat.length <= record.chatLenAtStart
                ) {
                    if (!allowUserBubbleOnTrunc || !record.truncInfo || tailMsg?.extra?.cacheRadar) {
                        return;
                    }
                }
                const existingTs = tailMsg?.extra?.cacheRadar?.ts || 0;
                if (isFallback && existingTs && (record.ts - existingTs) > 2000 && !isInPlace) {
                    return;
                }
                idx = tailIdx;
            } else {
                // Tail message is STILL the user's message (AI bubble hasn't been pushed yet, OR request was blocked/aborted with 0 output!)
                // CRITICAL FIX for Bug #5: NEVER walk backwards past the user's message onto chat[0] (greeting) or the previous AI turn!
                if (!allowUserBubbleOnTrunc || !record.truncInfo) {
                    return;
                }
                // Request was truncated/blocked/aborted and SillyTavern created no AI bubble: attach right below this user bubble so billing is visible!
                idx = tailIdx;
            }
        }

        if (idx < 0 || !chat[idx]) return;
        // Also ensure DOM element actually exists before clearing pendingAttachRecord during early fallback
        const domExists = Boolean(document.querySelector(`.mes[mesid="${idx}"] .mes_text`));
        if (isFallback && !domExists && (Date.now() - record.ts) < 2500) {
            return;
        }

        const slim = makeSlimRecord(record);
        chat[idx].extra = chat[idx].extra || {};
        chat[idx].extra.cacheRadar = slim;

        // Sync into active swipe_info so swiping left/right preserves per-swipe bills!
        const swipeId = chat[idx].swipe_id;
        if (Array.isArray(chat[idx].swipe_info) && typeof swipeId === 'number') {
            chat[idx].swipe_info[swipeId] = chat[idx].swipe_info[swipeId] || {};
            chat[idx].swipe_info[swipeId].extra = chat[idx].swipe_info[swipeId].extra || {};
            chat[idx].swipe_info[swipeId].extra.cacheRadar = slim;
        }

        runtime.pendingAttachRecord = null;
        pushDebugLog('attach_pill', `floor=#${idx} isUser=${Boolean(chat[idx].is_user)} hit=${record.hitPct}% code=${record.diag?.code || '-'} trunc=${record.truncInfo?.type || 'no'} fallback=${isFallback}`);
        renderPillForMessage(idx, record);
        try {
            if (typeof ctx.saveChat === 'function') {
                Promise.resolve(ctx.saveChat()).catch(() => {});
            }
        } catch {}
    }

    function buildAgentDebugPrompt(rec, settings) {
        const m = rec.diagMeta || {};
        const d = rec.diag || {};
        const includeRaw = Boolean(settings?.includeDebugSnippet);
        const diffSection = includeRaw && d.diffSnippet
            ? `- 首处差异原文片段（用户主动开启附带）：\n${d.diffSnippet}`
            : `- 差异定位元信息（已脱敏，不含原文）：${d.diffMeta || '系统前缀哈希一致，请重点排查对话中段深度注入插件偏移、动态世界书插入或服务端分片/超时。'}`;

        const lines = [
            '我在 SillyTavern（酒馆）使用 API 时出现了缓存未完全命中，以下是「账单雷达 ST-CacheRadar」采集的前后两楼技术快照（默认已脱敏），请帮我定位前缀缓存中断原因并给出修复建议：',
            '',
            '【本次请求实测数据】',
            `- 模型：${rec.model}（预设：${m.presetName || '未知'}）`,
            `- 总输入：${rec.promptTokens} tok ｜ 命中缓存：${rec.cachedTokens} tok（${rec.hitPct}%）｜ 未命中：${rec.uncachedTokens} tok`,
            `- 正文输出：${rec.outputTokens} tok ｜ 隐藏思考：${rec.thoughtsTokens} tok`,
            rec.totalMs ? `- 首字耗时 / 完整耗时：${fmtSec(rec.ttftMs)} / ${fmtSec(rec.totalMs)}` : '',
            d.gapSec != null ? `- 距上一楼间隔：${fmtDuration(d.gapSec)}` : '',
            '',
            '【前缀与消息队列指纹对比（上楼 → 本楼）】',
            `- systemInstruction 哈希：${m.prevSysHash || '无'} (${m.prevSysLen || 0}字) → ${m.currSysHash || rec.sysHash || '无'} (${m.currSysLen || 0}字)`,
            `- 对话首条(c0) 哈希：${m.prevC0Hash || '无'} → ${m.currC0Hash || '无'}`,
            `- 可见对话消息数：${m.prevChatMsgCount || 0} → ${m.currChatMsgCount || 0}`,
            `- 插件初步归因：[${d.code || 'UNKNOWN'}] ${d.reason || '无'}`,
            diffSection,
            '',
            '【请帮我排查】',
            '1. 根据命中 token 数与哈希对比，判断缓存是在 systemInstruction、对话开头还是对话中段断开；',
            '2. 列出最可能的 1～2 个酒馆插件/预设/世界书原因及排查步骤。',
        ].filter(Boolean);
        return lines.join('\n');
    }

    function fmtRmbUsd(usd, settings, usdDigits = 2) {
        const rate = Number(settings.usdToRmb || 6.68);
        const u = Number(usd || 0);
        const rmbStr = `¥${(u * rate).toFixed(2)}`;
        return settings.showUsd ? `${rmbStr} ($${u.toFixed(usdDigits)})` : rmbStr;
    }

    function getTurnUsd(turn, settings) {
        if (!turn) return 0;
        if (typeof turn.promptTokens === 'number' && turn.promptTokens > 0) {
            const p = getPricing(turn.model, turn.promptTokens, settings, turn.source || '');
            const bt = computeBillableTokens(turn);
            return (
                bt.uncachedTokens * p.inRate +
                bt.cacheCreateTokens * p.inRate * 1.25 +
                bt.cachedTokens * p.cacheRate +
                (bt.visibleOutputTokens + bt.thoughtsTokens) * p.outRate
            ) / 1e6;
        }
        if (typeof turn.usd === 'number') return turn.usd;
        const rate = Number(settings.usdToRmb || 6.68);
        return typeof turn.rmb === 'number' ? turn.rmb / rate : 0;
    }

    function getTurnSavedUsd(turn, settings, liveUsd) {
        if (!turn) return 0;
        if (typeof turn.promptTokens === 'number' && turn.promptTokens > 0) {
            const p = getPricing(turn.model, turn.promptTokens, settings, turn.source || '');
            const bt = computeBillableTokens(turn);
            const fullUsd = (bt.promptTokens * p.inRate + (bt.visibleOutputTokens + bt.thoughtsTokens) * p.outRate) / 1e6;
            const u = typeof liveUsd === 'number' ? liveUsd : getTurnUsd(turn, settings);
            return Math.max(0, fullUsd - u);
        }
        const rate = Number(settings.usdToRmb || 6.68);
        return Number(turn.savedUsd ?? (turn.savedRmb ? turn.savedRmb / rate : 0));
    }

    function getModelTierLabel(model, settings, source = '') {
        return getPricing(model || '', 0, settings, source).label;
    }

    function findCompatibleSameModelBaseline(rec, settings) {
        if (!rec || !rec.model) return null;
        const recTier = getModelTierLabel(rec.model, settings, rec.source || '');
        const candidates = [];
        const byModelBase = settings.stats?.baselineByModel?.[recTier];
        if (byModelBase) candidates.push(byModelBase);
        const legacyBase = settings.stats?.baselineTurn;
        if (legacyBase && getModelTierLabel(legacyBase.model, settings, legacyBase.source || '') === recTier) {
            candidates.push(legacyBase);
        }
        for (const h of (settings.history || [])) {
            if (h && h.isMainChatCall !== false && (h.hitPct < 20 || h.thoughtsTokens > 200)) {
                if (getModelTierLabel(h.model, settings, h.source || '') === recTier) {
                    candidates.push(h);
                }
            }
        }
        for (const c of candidates) {
            if (!c || !c.promptTokens || !rec.promptTokens) continue;
            // Strict guard: NEVER mix different models AND NEVER mix wildly different chat lengths (>28% delta)
            const scaleRatio = Math.abs(c.promptTokens - rec.promptTokens) / rec.promptTokens;
            if (scaleRatio <= 0.28 && c.thoughtsTokens > 200 && rec.thoughtsTokens <= 50) {
                return { base: c, tierLabel: recTier };
            }
        }
        return null;
    }

    function stripMoneyText(str) {
        return String(str || '')
            .replace(/本楼多花约\s*¥[\d.]+\s*，且/g, '')
            .replace(/，已触发\s*2\s*倍长上下文计费/g, '')
            .replace(/计费/g, '');
    }

    function buildCostBreakdownHtml(rec, settings) {
        const bt = computeBillableTokens(rec);
        if (settings.hideMoneyMode) {
            const totalTok = Math.max(1, bt.cachedTokens + bt.uncachedTokens + bt.cacheCreateTokens + bt.visibleOutputTokens + bt.thoughtsTokens);
            const pctTok = v => Math.max(0, Math.round((v / totalTok) * 100));
            const tokParts = [
                { key: 'cache', label: '命中缓存', val: bt.cachedTokens, p: pctTok(bt.cachedTokens), cls: 'stcr-seg-cache', color: '#34d399' },
                { key: 'in', label: '未命中输入', val: bt.uncachedTokens + bt.cacheCreateTokens, p: pctTok(bt.uncachedTokens + bt.cacheCreateTokens), cls: 'stcr-seg-in', color: '#fbbf24' },
                { key: 'out', label: '正文输出', val: bt.visibleOutputTokens, p: pctTok(bt.visibleOutputTokens), cls: 'stcr-seg-out', color: '#a78bfa' },
                { key: 'think', label: '隐藏思考', val: bt.thoughtsTokens, p: pctTok(bt.thoughtsTokens), cls: 'stcr-seg-think', color: '#f87171' },
            ];
            const segsHtml = tokParts
                .filter(x => x.val > 0)
                .map(x => `<div class="${x.cls}" style="width:${(x.val / totalTok * 100).toFixed(1)}%" title="${x.label} ${x.val.toLocaleString()} tok"></div>`)
                .join('');
            const legendHtml = tokParts
                .filter(x => x.val > 0 || x.key === 'cache')
                .map((x, idx) => `<span class="stcr-bd-item"><span class="stcr-bd-dot" style="background:${x.color}"></span>${x.label} ${(x.val >= 1000 ? (x.val / 1000).toFixed(1) + 'k' : x.val)} (${idx === 0 ? `占全楼${x.p}%` : `${x.p}%`})</span>`)
                .join('');
            return `
            <div class="stcr-breakdown">
                <div class="stcr-bd-head">
                    <b>📦 全楼 Token 占比（含输入+输出）</b>
                    <span style="opacity:0.85;">输入缓存命中率 ${rec.hitPct.toFixed(1)}%</span>
                </div>
                <div class="stcr-bd-bar">${segsHtml}</div>
                <div class="stcr-bd-legend">${legendHtml}</div>
            </div>`;
        }

        const rate = Number(settings.usdToRmb || 6.68);
        const pricing = getPricing(rec.model, rec.promptTokens, settings, rec.source || '');
        const cacheRmb = (bt.cachedTokens * pricing.cacheRate / 1e6) * rate;
        const uncachedRmb = ((bt.uncachedTokens * pricing.inRate + bt.cacheCreateTokens * pricing.inRate * 1.25) / 1e6) * rate;
        const outRmb = (bt.visibleOutputTokens * pricing.outRate / 1e6) * rate;
        const thinkRmb = (bt.thoughtsTokens * pricing.outRate / 1e6) * rate;
        const total = Math.max(0.0001, cacheRmb + uncachedRmb + outRmb + thinkRmb);

        const pct = v => Math.max(0, Math.round((v / total) * 100));
        const parts = [
            { key: 'out', label: '正文输出', val: outRmb, p: pct(outRmb), cls: 'stcr-seg-out', color: '#a78bfa' },
            { key: 'in', label: '未命中输入', val: uncachedRmb, p: pct(uncachedRmb), cls: 'stcr-seg-in', color: '#fbbf24' },
            { key: 'cache', label: '缓存输入', val: cacheRmb, p: pct(cacheRmb), cls: 'stcr-seg-cache', color: '#34d399' },
            { key: 'think', label: '隐藏思考', val: thinkRmb, p: pct(thinkRmb), cls: 'stcr-seg-think', color: '#f87171' },
        ];
        const top = [...parts].sort((a, b) => b.val - a.val)[0];
        const segsHtml = parts
            .filter(x => x.val > 0.0001)
            .map(x => `<div class="${x.cls}" style="width:${(x.val / total * 100).toFixed(1)}%" title="${x.label} ¥${x.val.toFixed(2)}"></div>`)
            .join('');
        const legendHtml = parts
            .filter(x => x.val >= 0.004 || x.key === 'out' || x.key === 'cache')
            .map(x => `<span class="stcr-bd-item"><span class="stcr-bd-dot" style="background:${x.color}"></span>${x.label} ¥${x.val.toFixed(2)} (${x.p}%)</span>`)
            .join('');

        return `
        <div class="stcr-breakdown">
            <div class="stcr-bd-head">
                <b>💰 本楼费用分布</b>
                <span style="opacity:0.8;">最大开销：${top.label} (${top.p}%)</span>
            </div>
            <div class="stcr-bd-bar">${segsHtml}</div>
            <div class="stcr-bd-legend">${legendHtml}</div>
        </div>`;
    }

    function buildPillHtml(rec) {
        const settings = getSettings();
        const hideMoney = Boolean(settings.hideMoneyMode);
        const rate = Number(settings.usdToRmb || 6.68);
        const liveUsd = getTurnUsd(rec, settings);
        const liveSavedUsd = getTurnSavedUsd(rec, settings, liveUsd);
        const liveFullUsd = liveUsd + liveSavedUsd;
        const liveRmb = liveUsd * rate;
        const liveSavedRmb = liveSavedUsd * rate;
        const liveFullRmb = liveFullUsd * rate;

        const levelCls = `stcr-${rec.truncInfo ? 'bad' : (rec.diag?.level || 'mid')}`;
        const hitText = rec.cachedTokens > 0
            ? `缓存 <b>${rec.hitPct.toFixed(0)}%</b>`
            : `缓存 <b>0%</b>`;
        const saveHtml = (!hideMoney && liveSavedRmb >= 0.01)
            ? `<span class="stcr-save">省¥${liveSavedRmb.toFixed(2)}</span>`
            : '';
        const rawTruncTag = rec.truncInfo?.tag || '';
        const displayTruncTag = hideMoney ? rawTruncTag.replace(/仍计费|计费/g, '').replace(/\(估算\)/g, '') : rawTruncTag;
        const truncTagHtml = displayTruncTag
            ? `<span class="stcr-short-tag stcr-tag-trunc">${escapeHtml(displayTruncTag)}</span>`
            : '';
        const shortTagHtml = rec.diag?.shortTag
            ? `<span class="stcr-short-tag ${rec.diag.level === 'mid' ? 'stcr-tag-mid' : ''}">${escapeHtml(rec.diag.shortTag)}</span>`
            : (hideMoney && rec.diag?.code === 'HIT' && !displayTruncTag ? `<span class="stcr-save">健康命中</span>` : '');
        const thoughtWarn = !isExplicitReasoningModel(rec.model) && rec.thoughtsTokens > Number(settings.thoughtsWarnThreshold || 150);
        const lockIcon = (rec.okLockMode === 'auto_injected' || rec.okLockMode === 'preset_builtin' || rec.thoughtsTokens <= 10) ? '🔒' : '';
        const thoughtHtml = thoughtWarn
            ? `<span class="stcr-sep">·</span><span class="stcr-warn-tag">🔴思考 ${rec.thoughtsTokens}</span>`
            : '';
        const overHtml = rec.over200k ? `<span class="stcr-sep">·</span><span class="stcr-warn-tag">${hideMoney ? '🔴&gt;200K超长' : '🔴&gt;200K双倍'}</span>` : '';
        const origPriceHtml = (!hideMoney && liveFullRmb > liveRmb + 0.05)
            ? `<span class="stcr-orig-price">¥${liveFullRmb.toFixed(2)}</span>`
            : '';
        const approxPrefix = rec.isEstimated ? '≈' : '';
        const pillPriceText = settings.showUsd
            ? `${approxPrefix}¥${liveRmb.toFixed(2)} <span style="opacity:0.75;font-weight:500;font-size:11px;">(${approxPrefix}$${liveUsd.toFixed(2)})</span>`
            : `${approxPrefix}¥${liveRmb.toFixed(2)}`;
        const priceLeadHtml = hideMoney
            ? ''
            : `<span class="stcr-cost">${pillPriceText}</span>${origPriceHtml}${saveHtml}<span class="stcr-sep">·</span>`;
        const timingPillHtml = rec.totalMs > 0
            ? `<span class="stcr-sep">·</span><span style="opacity:0.72;font-size:11px;" title="首字 ${fmtSec(rec.ttftMs)} / 完整 ${fmtSec(rec.totalMs)}">${lockIcon}${fmtSec(rec.totalMs)}</span>`
            : (lockIcon ? `<span class="stcr-sep">·</span><span style="opacity:0.72;font-size:11px;">${lockIcon}</span>` : '');
        const bt = computeBillableTokens(rec);
        const tokPerSec = rec.totalMs > 0 && bt.visibleOutputTokens > 0
            ? ` (${Math.round(bt.visibleOutputTokens / (rec.totalMs / 1000))} tok/s)`
            : '';
        const timingMetaStr = rec.totalMs > 0 ? ` · ⏱ ${fmtSec(rec.ttftMs)}/${fmtSec(rec.totalMs)}${tokPerSec}` : '';

        const reasonOk = rec.diag?.code === 'HIT';
        const fixTipHtml = rec.diag?.fixTip
            ? `<div class="stcr-tip-line">💡 <b>建议：</b>${escapeHtml(rec.diag.fixTip)}</div>`
            : '';
        const alertsHtml = (rec.diag?.alerts || []).map(a => `<div class="stcr-reason-box">${escapeHtml(hideMoney ? stripMoneyText(a) : a)}</div>`).join('');
        const okLockCtaHtml = (rec.diag?.canOfferOkLock && !settings.autoOkLock)
            ? `<button type="button" class="stcr-inline-cta" data-stcr-enable-lock="1">🔒 一键开启 Gemini 4「OK」省思考锁</button>`
            : '';
        const copyDiagCtaHtml = (!reasonOk && rec.diag?.code !== 'BELOW_MIN')
            ? `<button type="button" class="stcr-inline-cta stcr-cta-blue" data-stcr-copy-diag="1">🤖 复制 AI 排障诊断包</button>`
            : '';
        const advCtaHtml = `<button type="button" class="stcr-inline-cta stcr-cta-blue" data-stcr-open-adv="1">📊 ${hideMoney ? 'Token 分布图' : 'Token 拆分图'}</button>`;
        const ctaRowHtml = `<div class="stcr-cta-row">${advCtaHtml}${okLockCtaHtml}${copyDiagCtaHtml}</div>`;
        const diffHtml = rec.diag?.diffSnippet
            ? `<div class="stcr-diff-snippet">${escapeHtml(rec.diag.diffSnippet).replace(/\n/g, '<br>')}</div>`
            : '';

        let compareHtml = '';
        if (!hideMoney && rec.isMainChatCall && rec.hitPct >= 50) {
            const matched = findCompatibleSameModelBaseline(rec, settings);
            const base = matched?.base;
            const baseUsd = base ? getTurnUsd(base, settings) : 0;
            if (base && baseUsd > liveFullUsd + 0.015 && baseUsd > liveUsd + 0.02) {
                const dropPct = Math.round(((baseUsd - liveUsd) / baseUsd) * 100);
                const tDiff = ` ｜ 隐藏思考 ${base.thoughtsTokens} → ${rec.thoughtsTokens} tok`;
                compareHtml = `<div class="stcr-reason-box stcr-reason-ok"><b>✨ 同模型优化对比（${escapeHtml(matched.tierLabel)}）：</b>单楼 ${fmtRmbUsd(baseUsd, settings, 2)} → <b>${fmtRmbUsd(liveUsd, settings, 2)}</b>（直降 ${dropPct}%${tDiff}）</div>`;
            } else if (liveSavedRmb >= 0.02 && liveFullUsd > 0) {
                const dropPct = Math.round((liveSavedUsd / liveFullUsd) * 100);
                compareHtml = `<div class="stcr-reason-box stcr-reason-ok"><b>✨ 本楼缓存实省：</b>无缓存原价 ${fmtRmbUsd(liveFullUsd, settings, 2)} → 实付 <b>${fmtRmbUsd(liveUsd, settings, 2)}</b>（省 ¥${liveSavedRmb.toFixed(2)} · 直降 ${dropPct}%）</div>`;
            }
        }

        const lockRowText = rec.okLockMode === 'auto_injected'
            ? '插件自动注入（未改原预设）'
            : rec.okLockMode === 'preset_builtin'
                ? '原预设自带'
                : '未开启';

        const truncNoteStr = rec.truncInfo?.note
            ? (hideMoney ? rec.truncInfo.note.replace(/，已消耗.*$|，已产生.*$|，已发送.*$|，已跑出.*$/g, '。') : rec.truncInfo.note)
            : '';
        const totalTurnTok = bt.promptTokens + bt.visibleOutputTokens + bt.thoughtsTokens;
        const footerRightHtml = hideMoney
            ? `<span>本楼总计 <b>${totalTurnTok.toLocaleString()} tok</b></span>`
            : `<span>原价 ¥${liveFullRmb.toFixed(2)} → <b>${fmtRmbUsd(liveUsd, settings, 3)}</b></span>`;

        return `
        <div class="stcr-pill-wrap" data-stcr="1">
            <div class="stcr-pill ${levelCls}" title="点击展开缓存诊断与 Token 结构">
                <span class="stcr-dot"></span>
                ${priceLeadHtml}
                <span>${hitText}</span>
                ${truncTagHtml}
                ${shortTagHtml}
                ${thoughtHtml}
                ${overHtml}
                ${timingPillHtml}
            </div>
            <div class="stcr-detail">
                ${truncNoteStr ? `<div class="stcr-reason-box" style="margin-top:0;margin-bottom:8px;"><b>⚠️ 截断/中断提醒：</b>${escapeHtml(truncNoteStr)}</div>` : ''}
                <div class="stcr-reason-box ${reasonOk ? 'stcr-reason-ok' : ''}" style="margin-top:0;margin-bottom:8px;">
                    <b>${reasonOk ? '✅ ' : '🔍 '}</b>${escapeHtml(rec.diag?.reason || '暂无')}
                    ${fixTipHtml}
                    ${diffHtml}
                </div>
                ${buildCostBreakdownHtml(rec, settings)}
                <div class="stcr-mini-metrics">
                    <div class="stcr-mm-cell"><div class="stcr-mm-lbl">命中 / 总输入</div><div class="stcr-mm-val">${(rec.cachedTokens/1000).toFixed(1)}k / ${(rec.promptTokens/1000).toFixed(1)}k</div></div>
                    <div class="stcr-mm-cell"><div class="stcr-mm-lbl">正文输出</div><div class="stcr-mm-val">${bt.visibleOutputTokens.toLocaleString()} tok</div></div>
                    <div class="stcr-mm-cell"><div class="stcr-mm-lbl">隐藏思考</div><div class="stcr-mm-val ${thoughtWarn ? 'stcr-warn-tag' : ''}">${rec.thoughtsTokens.toLocaleString()} tok (${lockRowText === '未开启' ? '未锁' : '已锁'})</div></div>
                </div>
                <div style="font-size:11px;opacity:0.74;margin-top:6px;display:flex;justify-content:space-between;flex-wrap:wrap;gap:4px;">
                    <span>${escapeHtml(rec.model)}${timingMetaStr}</span>
                    ${footerRightHtml}
                </div>
                ${compareHtml}
                ${alertsHtml}
                ${ctaRowHtml}
            </div>
        </div>`;
    }

    function renderPillForMessage(mesId, rec) {
        const settings = getSettings();
        if (!settings.enabled || !settings.showMessagePill || !rec) return;
        const mesEl = document.querySelector(`.mes[mesid="${mesId}"]`);
        if (!mesEl) return;
        const textEl = mesEl.querySelector('.mes_text');
        if (!textEl) return;

        mesEl.querySelectorAll('.stcr-pill-wrap[data-stcr="1"]').forEach(n => n.remove());
        const wrapper = document.createElement('div');
        wrapper.innerHTML = buildPillHtml(rec).trim();
        const node = wrapper.firstElementChild;
        if (!node) return;

        const pill = node.querySelector('.stcr-pill');
        const detail = node.querySelector('.stcr-detail');
        if (pill && detail) {
            pill.addEventListener('click', (e) => {
                e.stopPropagation();
                detail.classList.toggle('stcr-open');
            });
            detail.addEventListener('click', (e) => e.stopPropagation());
        }
        const ctaBtn = node.querySelector('[data-stcr-enable-lock="1"]');
        if (ctaBtn) {
            ctaBtn.addEventListener('click', (e) => {
                e.stopPropagation();
                const s = getSettings();
                s.autoOkLock = true;
                saveSettings();
                const chk = document.getElementById('stcr-opt-oklock');
                if (chk) chk.checked = true;
                updateDashboardUI();
                ctaBtn.textContent = '✅ 已开启 OK 锁（下楼生效）';
                ctaBtn.disabled = true;
                if (typeof toastr !== 'undefined') {
                    toastr.success('已开启自动「OK」思考锁（仅 Gemini 4 生效，不改原预设）', '账单雷达');
                }
            });
        }
        const copyDiagBtn = node.querySelector('[data-stcr-copy-diag="1"]');
        if (copyDiagBtn) {
            copyDiagBtn.addEventListener('click', async (e) => {
                e.stopPropagation();
                const s = getSettings();
                const promptText = buildAgentDebugPrompt(rec, s);
                const mode = await copyTextReliable(promptText, '已复制 AI 排障诊断包！');
                if (mode !== 'modal') {
                    copyDiagBtn.textContent = s.includeDebugSnippet ? '✅ 已复制（含片段）' : '✅ 已复制（已脱敏）';
                }
            });
        }
        const openAdvBtn = node.querySelector('[data-stcr-open-adv="1"]');
        if (openAdvBtn) {
            openAdvBtn.addEventListener('click', (e) => {
                e.stopPropagation();
                openAdvancedView(mesId, rec.ts);
            });
        }
        textEl.insertAdjacentElement('afterend', node);
    }

    function clearAllRenderedPills() {
        document.querySelectorAll('.stcr-pill-wrap[data-stcr="1"]').forEach(n => n.remove());
    }

    function renderAllSavedPillsInChat() {
        const settings = getSettings();
        if (!settings.enabled || !settings.showMessagePill) {
            clearAllRenderedPills();
            return;
        }
        const chat = getCtx()?.chat;
        if (!Array.isArray(chat)) return;
        for (let i = Math.max(0, chat.length - 40); i < chat.length; i++) {
            const rec = chat[i]?.extra?.cacheRadar;
            if (rec) renderPillForMessage(i, rec);
        }
    }

    const AI_SELF_CHECK_PROMPT = '请对上传的酒馆预设/角色卡/世界书做只读体检，勿乱删灵魂设定：1.统计chatHistory前后启用字数，标出后置静态大块、前置动态宏、前置🟢绿灯关键词世界书（进退场会炸整单缓存）与G4失效的thinkingBudget:0；2.挑出可精简的重复设定、过长思考链与末尾行动选项提示，必须列修改前后Diff对比供我核对（并提醒哪些改动如绿灯改蓝灯常驻会增加每楼基础Token）；3.打0-100分，列可前移项与须留后的强约束，确认Diff后再保原identifier导出。';

    async function scanActiveWorldbooks(ctx) {
        const result = {
            bookNames: [],
            preKeywordEntries: [],
            preKeywordChars: 0,
            constantChars: 0,
            dynamicMacroEntries: [],
        };
        try {
            const names = new Set();
            // 1. Global active worldbooks from DOM #world_info or settings
            const wiSel = document.getElementById('world_info');
            if (wiSel && wiSel.selectedOptions) {
                for (const opt of Array.from(wiSel.selectedOptions)) {
                    const txt = String(opt.textContent || opt.value || '').trim();
                    if (txt && !/^[-—\s]*none|^无$/i.test(txt)) names.add(txt);
                }
            }
            const globalSel = ctx?.worldInfoSettings?.world_info?.globalSelect;
            if (Array.isArray(globalSel)) {
                for (const n of globalSel) if (n) names.add(String(n));
            }
            // 2. Chat-bound worldbook
            const chatWi = ctx?.chatMetadata?.world_info;
            if (chatWi) names.add(String(chatWi));
            // 3. Active character primary & extra worldbooks
            const ch = (ctx?.characters && ctx?.characterId !== undefined && ctx?.characterId !== null)
                ? ctx.characters[ctx.characterId]
                : null;
            const charPrimaryWi = ch?.data?.extensions?.world;
            if (charPrimaryWi) names.add(String(charPrimaryWi));
            if (ch?.avatar) {
                const charNameKey = String(ch.avatar).replace(/\.[^.]+$/, '');
                const charLore = ctx?.worldInfoSettings?.world_info?.charLore;
                if (Array.isArray(charLore)) {
                    const found = charLore.find(x => x && x.name === charNameKey);
                    if (Array.isArray(found?.extraBooks)) {
                        for (const b of found.extraBooks) if (b) names.add(String(b));
                    }
                }
            }

            const dynamicMacroRe = /\{\{(?!\/\/)(random|roll|pick|time|date|isotime|isodate|datetimeformat|weekday|idle_duration|lastUserMessage|lastMessage|lastMessageId)(?:::|\s|\}\})/i;
            const headers = (typeof ctx?.getRequestHeaders === 'function')
                ? ctx.getRequestHeaders()
                : { 'Content-Type': 'application/json' };

            const inspectEntryList = (bookLabel, entriesRaw) => {
                const list = Array.isArray(entriesRaw)
                    ? entriesRaw
                    : (entriesRaw && typeof entriesRaw === 'object' ? Object.values(entriesRaw) : []);
                for (const e of list) {
                    if (!e || e.disable === true || e.enabled === false) continue;
                    const c = String(e.content || '');
                    const eName = String(e.comment || (Array.isArray(e.key) ? e.key[0] : '') || '未命名词条').trim();
                    const isConst = Boolean(e.constant);
                    const pos = Number(e.position ?? 1);
                    const depth = Number(e.depth ?? 4);
                    // In ST World Info: pos 4 is @D depth in chat; pos 0/1/2/3/5/6 or high @D inject into/near prefix!
                    const isPrefixOrEarly = (pos !== 4) || (depth > 6);
                    if (isConst) {
                        result.constantChars += c.length;
                    } else if (isPrefixOrEarly) {
                        result.preKeywordChars += c.length;
                        result.preKeywordEntries.push(`${eName}(${c.length}字)`);
                    }
                    const dm = c.match(dynamicMacroRe);
                    if (dm && (isConst || isPrefixOrEarly)) {
                        result.dynamicMacroEntries.push(`${bookLabel}:${eName} → ${dm[0]}`);
                    }
                }
            };

            if (names.size > 0) {
                for (const name of names) {
                    try {
                        const res = await fetch('/api/worldinfo/get', {
                            method: 'POST',
                            headers,
                            body: JSON.stringify({ name }),
                        });
                        if (res.ok) {
                            const data = await res.json();
                            if (data && data.entries) {
                                result.bookNames.push(name);
                                inspectEntryList(name, data.entries);
                            }
                        }
                    } catch {}
                }
            } else if (ch?.data?.character_book?.entries) {
                result.bookNames.push(ch.data.character_book.name || '角色内嵌世界书');
                inspectEntryList('角色世界书', ch.data.character_book.entries);
            }
        } catch {}
        return result;
    }

    // Comprehensive read-only Pitfall Health Checkup + Interactive Self-Check Checklist (v1.9.0)
    async function auditCurrentPreset() {
        const ctx = getCtx();
        const oai = ctx?.chatCompletionSettings;
        const settings = getSettings();
        settings.pitfallChecklist = (settings.pitfallChecklist && typeof settings.pitfallChecklist === 'object') ? settings.pitfallChecklist : {};

        if (!oai || !Array.isArray(oai.prompts)) {
            return { score: 0, html: '未检测到当前 Chat Completion 预设。' };
        }
        const presetName = oai.preset_settings_openai || '当前预设';
        const activeModel = getActiveModelName();
        const isGemini = /gemini/i.test(activeModel) || String(oai.chat_completion_source || '') === 'makersuite';
        const pmap = {};
        for (const p of oai.prompts) {
            if (p && p.identifier) pmap[p.identifier] = p;
        }
        const { order } = resolveActivePromptOrder(oai);

        let seenChat = false;
        let preChars = 0;
        let postChars = 0;
        let depthInjectCount = 0;
        const cacheBusters = [];
        const depthBusters = [];
        const preNonSys = [];
        const postFatBlocks = [];
        const cotEntries = [];
        const nextStepOptionEntries = [];
        let allEnabledText = '';

        const dynamicMacroRe = /\{\{(?!\/\/)(random|roll|pick|time|date|isotime|isodate|datetimeformat|weekday|idle_duration|lastUserMessage|lastMessage|lastMessageId)(?:::|\s|\}\})/i;
        const cotRe = /<thinking>|<thought>|思维链|思考链|cot\b|scratchpad/i;
        const nextStepOptionRe = /下一步[^\n]{0,16}(?:怎么做|行动|选项|建议|提示|走向)|行动选项|剧情选项|三个选项|可选行动|选择支|末尾[^\n]{0,10}选项/i;

        for (const item of order) {
            if (!item || !item.enabled) continue;
            if (item.identifier === 'chatHistory') {
                seenChat = true;
                continue;
            }
            const pr = pmap[item.identifier];
            if (!pr || pr.marker) continue;
            const c = String(pr.content || '');
            const pName = pr.name || item.identifier;
            allEnabledText += '\n' + c;

            if (cotRe.test(pName + '\n' + c)) {
                cotEntries.push(`${pName}(${c.length}字)`);
            }
            if (nextStepOptionRe.test(pName + '\n' + c)) {
                nextStepOptionEntries.push(pName);
            }

            if (pr.injection_position === 1) {
                depthInjectCount += 1;
                const dm = c.match(dynamicMacroRe);
                if (dm) depthBusters.push(`${pName} (@D${pr.injection_depth ?? 0}) → ${dm[0]}`);
                continue;
            }

            if (!seenChat) {
                preChars += c.length;
                if (pr.role && pr.role !== 'system') {
                    preNonSys.push(`${pName} (${pr.role})`);
                }
                const dm = c.match(dynamicMacroRe);
                if (dm) {
                    cacheBusters.push(`${pName} → ${dm[0]}`);
                }
            } else {
                postChars += c.length;
                if (c.length >= 600) {
                    postFatBlocks.push({ name: pName, len: c.length });
                }
            }
        }
        postFatBlocks.sort((a, b) => b.len - a.len);

        // Scan active Worldbooks for prefix green-light keyword-triggered entries
        const wbScan = await scanActiveWorldbooks(ctx);
        if (wbScan.dynamicMacroEntries.length) {
            cacheBusters.push(...wbScan.dynamicMacroEntries);
        }

        // Scan active Character Card + User Persona size (read-only)
        let charChars = 0;
        let charExChars = 0;
        let charNameLabel = '';
        try {
            const ch = (ctx?.characters && ctx?.characterId !== undefined && ctx?.characterId !== null)
                ? ctx.characters[ctx.characterId]
                : null;
            if (ch) {
                charNameLabel = ch.name || '';
                const ex = String(ch.mes_example || '');
                charExChars = ex.length;
                charChars += String(ch.description || '').length +
                    String(ch.personality || '').length +
                    String(ch.scenario || '').length +
                    ex.length +
                    String(ch.data?.system_prompt || '').length +
                    String(ch.data?.post_history_instructions || '').length;
            }
            charChars += String(ctx?.powerUserSettings?.persona_description || '').length;
        } catch {}

        // Scan recent chat habits from settings.history (last 30 requests)
        const hist = Array.isArray(settings.history) ? settings.history : [];
        const mainHist = hist.filter(r => r && r.isMainChatCall !== false);
        const sideHist = hist.filter(r => r && r.isMainChatCall === false);
        const regenTurns = mainHist.filter(r => r.reqType === 'regenerate' || r.diag?.code === 'REGENERATE_SHIFT');
        const swipeTurns = mainHist.filter(r => r.reqType === 'swipe');
        const sysDiffTurns = mainHist.filter(r => r.diag?.code === 'SYS_DIFF');
        const longPresetDrops = mainHist.filter(r => (r.promptTokens || 0) >= 15000 && (r.diag?.code === 'PRESET_SWITCHED' || r.diag?.code === 'PRESET_TOGGLE'));
        const idleTimeoutDrops = mainHist.filter(r => r.diag?.code === 'IDLE_TIMEOUT');
        const expensiveSideCalls = sideHist.filter(r => /argon|carbon|neon|pro|opus|sonnet/i.test(String(r.model || '')));

        let score = 100;
        const staticFindings = [];
        const habitFindings = [];
        const autoPassed = {};

        // 1. Static Config, Worldbook & Output Bloat Checks
        if (isGemini && oai.use_sysprompt === false) {
            score -= 15;
            staticFindings.push(`🔴 <b>未开启「使用系统提示词 (use_sysprompt)」</b>：Gemini 建议开启此项以将前置静态规则打包进 systemInstruction`);
        }

        if (cacheBusters.length) {
            score -= 30;
            staticFindings.push(`🔴 <b>前置炸缓存动态宏</b>：${cacheBusters.slice(0, 3).map(escapeHtml).join('、')} — 每楼变动会导致 0% 缓存（1.12 起还要多交 1.25 倍写入费），请关闭或移至 chatHistory 后`);
        } else {
            autoPassed.noMacro = true;
            staticFindings.push(`✅ 前置区（chatHistory 前）无随机/时间炸缓存动态宏`);
        }

        if (wbScan.preKeywordEntries.length > 0) {
            score -= 18;
            staticFindings.push(`🔴 <b>世界书含 ${wbScan.preKeywordEntries.length} 条前置「🟢绿灯关键词词条」</b>（共 ${wbScan.preKeywordChars.toLocaleString()} 字：${wbScan.preKeywordEntries.slice(0, 3).map(escapeHtml).join('、')}）：随对话关键词反复进退场会导致前缀第 1 万多字变动、整单缓存掉 0%！词条少建议改<b>🔵蓝灯永久常驻</b>，词条多请改 <b>@D 2~4 靠后注入</b>（⚠️注意：大量词条全改蓝灯常驻会增加每楼基础输入费用）`);
        } else if (wbScan.bookNames.length > 0) {
            autoPassed.wbStable = true;
            staticFindings.push(`✅ 当前世界书（${wbScan.bookNames.slice(0, 2).map(escapeHtml).join('、')}）无前置🟢绿灯横跳词条（🔵常驻 ${wbScan.constantChars.toLocaleString()} 字${wbScan.constantChars > 9000 ? '，常驻体量偏大注意基础字数开销' : ''}）`);
        }

        if (depthBusters.length) {
            score -= 10;
            staticFindings.push(`🟡 <b>@D 深度注入含动态宏</b>：${depthBusters.slice(0, 2).map(escapeHtml).join('、')} — 若深度靠前会截断中段缓存`);
        }

        if (preNonSys.length) {
            score -= 12;
            staticFindings.push(`🟡 <b>chatHistory 前存在非 system 角色</b>：${preNonSys.slice(0, 3).map(escapeHtml).join('、')} — 可能截断 systemInstruction 打包`);
        }

        const total = preChars + postChars;
        const postPct = total > 0 ? (postChars / total) * 100 : 0;
        const fatTopStr = postFatBlocks.length
            ? `（大块条目：${postFatBlocks.slice(0, 3).map(b => `${escapeHtml(b.name)} ${b.len}字`).join('、')}）`
            : '';
        if (postChars > 10000) {
            score -= 22;
            staticFindings.push(`🔴 <b>后置未缓存区过胖</b>：chatHistory 后有 <b>${postChars.toLocaleString()} 字</b>（占 ${postPct.toFixed(0)}%）${fatTopStr}，每楼全价重买！请将纯静态大块挪到 chatHistory 前，只留强约束在后面`);
        } else if (postChars > 6000) {
            score -= 10;
            staticFindings.push(`🟡 <b>后置未缓存区偏大</b>（${postChars.toLocaleString()} 字，占 ${postPct.toFixed(0)}%）${fatTopStr}，可把纯静态大块前移吃 0.5 折缓存`);
        } else {
            autoPassed.orderOk = true;
            staticFindings.push(`✅ 前后位置配比优秀：前置可缓存 ${preChars.toLocaleString()} 字 ｜ 后置仅 ${postChars.toLocaleString()} 字`);
        }

        if (isGemini4ThinkingModel(activeModel) || isGemini) {
            const hasPresetOkLock = OK_LOCK_REGEX.test(allEnabledText);
            const hasPluginOkLock = Boolean(settings.autoOkLock);
            const customBodyStr = String(oai.custom_include_body || '');
            const hasOldBudget0 = /thinkingBudget["']?\s*:\s*0/i.test(allEnabledText + '\n' + customBodyStr);
            if (hasPresetOkLock || hasPluginOkLock) {
                autoPassed.okLock = true;
                staticFindings.push(`✅ 已启用 Gemini 4 隐藏思考「OK 锁」（${hasPresetOkLock ? '原预设自带' : '插件自动尾注'}，压至 ~2 tok）`);
            } else if (hasOldBudget0) {
                score -= 18;
                staticFindings.push(`🔴 <b>残留失效的 thinkingBudget: 0</b>：对 Gemini 4 关不掉内置思考，后台易偷跑几千 tok！请开启上方「自动加 OK 思考锁」`);
            } else if (isGemini4ThinkingModel(activeModel)) {
                score -= 15;
                staticFindings.push(`🟡 未开启 Gemini 4 隐藏思考「OK 锁」（建议勾选上方自动 OK 锁防后台暗烧）`);
            }
        }

        if (charChars > 6500) {
            score -= 6;
            staticFindings.push(`🟡 <b>角色卡+自设人设偏重（共 ${charChars.toLocaleString()} 字${charExChars > 2000 ? `，其中示例对话 ${charExChars.toLocaleString()} 字` : ''}）</b>：1.12 起暖机写缓存收 1.25 倍，可让 AI 帮精简重复设定（<b>必看前后 Diff</b> 防砍丢魂）`);
        } else if (charChars > 0) {
            staticFindings.push(`✅ 当前角色卡${charNameLabel ? `「${escapeHtml(charNameLabel)}」` : ''}+自设体量适中（${charChars.toLocaleString()} 字）`);
        }

        if (nextStepOptionEntries.length) {
            score -= 8;
            staticFindings.push(`🟡 <b>检测到「下一步行动选项/提示」条目</b>（${nextStepOptionEntries.slice(0, 2).map(escapeHtml).join('、')}）：无论缓存怎么打折输出都最贵，建议关掉此类提示自己想怎么回，每楼立省几百输出 tok！`);
        } else {
            autoPassed.noNextOptions = true;
        }

        if (cotEntries.length) {
            staticFindings.push(`ℹ️ 已启用外显思考链（${cotEntries.slice(0, 2).map(escapeHtml).join('、')}）：外显思考链按高价输出计费，若单楼仍贵可适当压短思考链`);
        }

        if (!oai.stream_openai) {
            score -= 5;
            staticFindings.push(`🟡 当前「流式传输」为关闭状态：非流式可能拿不到实时缓存 usage，建议开启`);
        }

        // 2. Recent Gameplay & Habit Checks
        if (sysDiffTurns.length > 0) {
            const sampleTag = sysDiffTurns[0]?.diag?.shortTag || '前缀中段字数变动';
            score -= 10;
            habitFindings.push(`🟡 <b>近期捕获 ${sysDiffTurns.length} 次「${escapeHtml(sampleTag)}」整单掉 0% 缓存</b>：常见于前置<b>🟢绿灯关键词世界书</b>随对话反复进退场！少量词条建议改<b>🔵蓝灯永久常驻</b>，大量词条改 <b>@D 2~4</b>（注意全改常驻会增加单楼基础字数）`);
        } else if (mainHist.length >= 3 && wbScan.preKeywordEntries.length === 0) {
            autoPassed.wbStable = true;
        }

        if (regenTurns.length > 0) {
            score -= 10;
            habitFindings.push(`🟡 <b>近期使用了 ${regenTurns.length} 次 Regenerate 重新生成</b>：删楼重发极易导致楼层与深度注入错位炸缓存！重刷请改用气泡右下角<b>滑块（Swipe &gt;）</b>替代`);
        } else if (mainHist.length > 0) {
            autoPassed.useSwipe = true;
            habitFindings.push(`✅ 重刷习惯健康：近期零 Regenerate 删楼重发${swipeTurns.length ? `（已用滑块切换 ${swipeTurns.length} 次）` : ''}`);
        }

        if (expensiveSideCalls.length > 0) {
            const mNames = [...new Set(expensiveSideCalls.map(r => r.model))].slice(0, 2).map(escapeHtml).join('/');
            score -= 12;
            habitFindings.push(`🔴 <b>检测到后台总结/副请求使用了高价模型（${mNames}）</b>：总结记得拉到 20 多楼一次，并单独换成<b>其他便宜模型（如 Flash）</b>跑！`);
        } else if (sideHist.length > 0) {
            autoPassed.cheapSummary = true;
            habitFindings.push(`✅ 后台副请求/总结已使用轻量模型`);
        }

        if (longPresetDrops.length > 0) {
            score -= 8;
            habitFindings.push(`🟡 <b>近期在长文中途切预设/动开关 ${longPresetDrops.length} 次</b>：大文本切一次就重交整段暖机费，建议<b>先开短文小窗定好风格</b>再跑长线`);
        } else if (mainHist.length >= 3) {
            autoPassed.shortTest = true;
        }

        if (idleTimeoutDrops.length >= 2) {
            score -= 5;
            habitFindings.push(`🟡 <b>近期有 ${idleTimeoutDrops.length} 次闲置超保活期断聊重暖机</b>：1.12 起 G4 写缓存收 1.25 倍且默认仅保活 5 分钟，尽量盯右下角秒表集中连聊`);
        } else if (mainHist.length >= 3) {
            autoPassed.contChat = true;
        }

        if (!habitFindings.length) {
            habitFindings.push(`ℹ️ 暂未抓到近期操作坏习惯（跑几楼后可自动检测世界书横跳、Regenerate 错位、断聊超时与贵模型跑总结）`);
        }

        score = Math.max(0, Math.min(100, score));
        const badgeCls = score >= 85 ? 'stcr-score-good' : score >= 60 ? 'stcr-score-mid' : 'stcr-score-bad';

        // 3. Interactive 10-Item Pitfall Self-Check Table + Cost Trade-off Notice
        const CHECKLIST_ITEMS = [
            { key: 'okLock',        auto: autoPassed.okLock,        txt: '1. <b>开 OK 思考锁</b>：G4 关不掉内置思考，已开 OK 锁压到 2 tok' },
            { key: 'orderOk',       auto: autoPassed.orderOk,       txt: '2. <b>静态设定前移</b>：chatHistory 后的纯静态大块已挪到前面（强约束留后面）' },
            { key: 'noMacro',       auto: autoPassed.noMacro,       txt: '3. <b>清空前置动态宏</b>：chatHistory 前无 random / time 等每楼变动宏' },
            { key: 'wbStable',      auto: autoPassed.wbStable,      txt: '4. <b>世界书防进退场横跳</b>：前置🟢绿灯关键词词条少量改🔵蓝灯常驻、大量改 @D 靠后（注意全改常驻会增加单楼基础字数）' },
            { key: 'useSwipe',      auto: autoPassed.useSwipe,      txt: '5. <b>滑块代替 Regenerate</b>：重刷改用气泡右下角滑块切换，防删楼错位炸缓存' },
            { key: 'shortTest',     auto: autoPassed.shortTest,     txt: '6. <b>短文定风再跑长线</b>：不在几万字长文里频繁切预设/开关试风格' },
            { key: 'cheapSummary',  auto: autoPassed.cheapSummary,  txt: '7. <b>低频总结 + 换便宜模型</b>：20 多楼一总结，且总结单独绑便宜模型（如 Flash）' },
            { key: 'contChat',      auto: autoPassed.contChat,      txt: '8. <b>5 分钟内集中连聊</b>：应对 1.12 写缓存涨 1.25 倍新规，减少断聊重复暖机' },
            { key: 'trimDiff',      auto: false,                    txt: '9. <b>AI 精简卡与预设（必看 Diff）</b>：砍掉重复人设废话，逐条核对前后 Diff 防丢魂' },
            { key: 'trimCotOpt',    auto: autoPassed.noNextOptions, txt: '10. <b>压短思考链 + 关下一步提示</b>：输出永远死贵！关掉末尾选项提示自己想怎么回' },
        ];

        const doneCount = CHECKLIST_ITEMS.filter(it => Boolean(settings.pitfallChecklist[it.key] || it.auto)).length;

        const checklistRowsHtml = CHECKLIST_ITEMS.map(it => {
            const isChecked = Boolean(settings.pitfallChecklist[it.key] || it.auto);
            return `<label class="stcr-check-row ${isChecked ? 'stcr-chk-done' : ''}" data-stcr-chk-row="${it.key}">
                <input type="checkbox" data-stcr-chk="${it.key}" ${isChecked ? 'checked' : ''} />
                <span class="stcr-chk-txt">${it.txt}${it.auto ? '<span class="stcr-auto-ok">自动检测已达标</span>' : ''}</span>
            </label>`;
        }).join('');

        const html = `
            <div style="margin-bottom:6px;display:flex;justify-content:space-between;align-items:center;gap:6px;">
                <b>🩺 踩坑全面体检：「${escapeHtml(presetName)}」</b>
                <span class="${badgeCls}" style="font-weight:800;white-space:nowrap;">${score} / 100 分</span>
            </div>
            <div class="stcr-audit-sec-title"><span>🔍 预设 · 世界书 · 输出内鬼扫描</span><span style="opacity:0.68;font-weight:600;">纯只读零修改</span></div>
            <div>${staticFindings.map(f => `<div style="margin:3px 0;">${f}</div>`).join('')}</div>
            <div class="stcr-audit-sec-title"><span>🕹️ 近期操作习惯抓虫（近 ${hist.length} 次请求）</span></div>
            <div>${habitFindings.map(f => `<div style="margin:3px 0;">${f}</div>`).join('')}</div>
            <div style="margin-top:8px;padding:7px 9px;border-radius:8px;background:rgba(245,158,11,0.10);border:1px dashed rgba(217,119,6,0.38);font-size:11.2px;line-height:1.48;">
                <b>⚠️ 注意事项（改不好也可能增加费用！）：</b>① 世界书🟢绿灯改🔵蓝灯常驻、或常开可选条目会<b>增加每楼基础输入字数</b>（词条少很划算，几万字大世界书全开蓝灯反而变贵，量大请改 <code>@D 2~4</code>）；② 1.12 起 G4 写缓存收 1.25 倍，若只聊一两句就关窗/切卡，重前缀反而多交 25% 写入费。
            </div>
            <details class="stcr-check-fold" open>
                <summary class="stcr-check-summary">
                    <span>📝 10 项烧钱暗坑自查清单（点击逐项核对）</span>
                    <span id="stcr-chk-progress">${doneCount} / 10 已达标</span>
                </summary>
                <div class="stcr-check-list">${checklistRowsHtml}</div>
                <div style="margin-top:7px;display:flex;gap:6px;">
                    <button type="button" class="stcr-btn stcr-btn-primary" id="stcr-btn-copy-aiprompt" style="width:100%;font-size:11.3px;padding:5px 8px;">📋 复制「AI 体检 + 精简前后 Diff」自检词</button>
                </div>
            </details>
        `;
        return { score, html };
    }

    function positionFloatingChip(chip) {
        try {
            const sheld = document.getElementById('form_sheld') || document.getElementById('send_form');
            const h = sheld ? Math.round(sheld.getBoundingClientRect().height) : 76;
            // Offset above LittleWhiteBox's bottom-right circular widget (~110-150px) so both stay unobstructed
            const bottomPx = Math.max(158, Math.min(270, h + 96));
            chip.style.bottom = `${bottomPx}px`;
        } catch {}
    }

    function applyTheme(themeKey) {
        const valid = ['emerald', 'sakura', 'matcha', 'amethyst'];
        const t = valid.includes(themeKey) ? themeKey : 'emerald';
        document.body?.setAttribute('data-stcr-theme', t);
        document.querySelectorAll('.stcr-theme-btn').forEach(btn => {
            btn.classList.toggle('stcr-active', btn.getAttribute('data-theme') === t);
        });
    }

    function getLatestMainRecord(settings) {
        if (runtime.lastRecord && runtime.lastRecord.isMainChatCall !== false) {
            return runtime.lastRecord;
        }
        return (settings?.history || []).find(r => r && r.isMainChatCall !== false) || null;
    }

    function hydrateLastTurnFromHistory() {
        try {
            const settings = getSettings();
            let best = (settings.history || []).find(r => r && r.isMainChatCall !== false) || null;
            const chat = getCtx()?.chat;
            if (Array.isArray(chat)) {
                for (let i = chat.length - 1; i >= Math.max(0, chat.length - 15); i--) {
                    const r = chat[i]?.extra?.cacheRadar;
                    if (r && r.isMainChatCall !== false && r.ts && (!best || r.ts > best.ts)) {
                        best = r;
                        break;
                    }
                }
            }
            if (best && best.ts && (!runtime.lastTurnFinishedAt || best.ts > runtime.lastTurnFinishedAt)) {
                runtime.lastTurnFinishedAt = best.ts;
                runtime.lastTurnModel = best.model || '';
                if (!runtime.lastRecord) runtime.lastRecord = best;
                runtime.lastTurnTtlSec = getPricing(best.model, 0, settings, best.source || '').defaultTtlSec;
            }
        } catch {}
    }

    function fmtCountdownMMSS(sec) {
        const s = Math.max(0, Math.floor(sec));
        const mm = String(Math.floor(s / 60)).padStart(2, '0');
        const ss = String(s % 60).padStart(2, '0');
        return `${mm}:${ss}`;
    }

    function ensureFloatingChipElement() {
        let chip = document.getElementById('stcr-floating-chip');
        if (!chip && document.body) {
            chip = document.createElement('div');
            chip.id = 'stcr-floating-chip';
            chip.title = '账单雷达 ST-CacheRadar（点击打开扩展面板）';
            chip.addEventListener('click', (e) => {
                const s = getSettings();
                if (e.target && e.target.closest?.('[data-stcr-close="1"]')) {
                    e.stopPropagation();
                    s.showFloatingChip = false;
                    saveSettings();
                    const chk = document.getElementById('stcr-opt-chip');
                    if (chk) chk.checked = false;
                    updateFloatingChip();
                    return;
                }
                const header = document.querySelector('#stcr-drawer .inline-drawer-toggle');
                if (header) {
                    const extBtn = document.getElementById('extensions-settings-button');
                    if (extBtn && !document.getElementById('extensions_settings')?.offsetParent) {
                        extBtn.click();
                    }
                    setTimeout(() => {
                        const content = document.querySelector('#stcr-drawer .inline-drawer-content');
                        if (content && getComputedStyle(content).display === 'none') {
                            header.click();
                        }
                        header.scrollIntoView({ behavior: 'smooth', block: 'center' });
                    }, 140);
                }
            });
            document.body.appendChild(chip);
        }
        return chip;
    }

    function updateFloatingChip() {
        try {
            const settings = getSettings();
            const chip = ensureFloatingChipElement();
            if (!chip) return;

            if (!runtime.lastTurnFinishedAt) {
                hydrateLastTurnFromHistory();
            }

            if (!settings.enabled || !settings.showFloatingChip || !shouldMonitorModel(getActiveModelName(), getActiveSourceName(), settings)) {
                chip.classList.remove('stcr-visible');
                chip.style.display = 'none';
                return;
            }

            positionFloatingChip(chip);
            chip.classList.add('stcr-visible');
            chip.style.display = 'inline-flex';
            chip.style.zIndex = '3150';
            chip.classList.remove('stcr-warm', 'stcr-cooling', 'stcr-cold');

            const estTtl = (settings.stats.observedMinTimeoutMissGapSec > 180 && settings.stats.observedMinTimeoutMissGapSec < 600)
                ? Math.round(settings.stats.observedMinTimeoutMissGapSec * 0.85)
                : (runtime.lastTurnTtlSec || 300);

            if (!runtime.lastTurnFinishedAt) {
                chip.classList.add('stcr-cold');
                chip.title = '缓存保活倒计时待命 · 发送第 1 楼后自动开始 05:00 实时倒计时（点击打开面板）';
                chip.innerHTML = `
                    <span class="stcr-chip-close" data-stcr-close="1" title="关闭浮标（可在扩展面板重新开启）">×</span>
                    <div class="stcr-tile-main"><span style="font-size:10px;">⏱</span><span>${fmtCountdownMMSS(estTtl)}</span></div>
                    <div class="stcr-tile-sub">待首楼</div>
                `;
                updateWarmthBarLive(settings, estTtl);
                return;
            }

            const elapsedSec = Math.max(0, Math.floor((Date.now() - runtime.lastTurnFinishedAt) / 1000));

            let dot = '🟢';
            let mainText = '';
            let subText = '';
            const rec = runtime.lastRecord;
            const hitStr = rec && typeof rec.hitPct === 'number' ? `中${rec.hitPct.toFixed(0)}%` : '保活中';

            if (elapsedSec < estTtl * 0.72) {
                chip.classList.add('stcr-warm');
                dot = '🟢';
                const remainSec = Math.max(1, estTtl - elapsedSec);
                mainText = fmtCountdownMMSS(remainSec);
                subText = hitStr;
                chip.title = `缓存保活倒计时 ${mainText} · 距上楼 ${fmtDuration(elapsedSec)} · ${hitStr}（点击打开面板）`;
            } else if (elapsedSec < estTtl) {
                chip.classList.add('stcr-cooling');
                dot = '🟡';
                const remainSec = Math.max(0, estTtl - elapsedSec);
                mainText = fmtCountdownMMSS(remainSec);
                subText = '快过期!';
                chip.title = `缓存即将过期（剩 ${mainText}）· 已闲置 ${fmtDuration(elapsedSec)}（点击打开面板）`;
            } else {
                chip.classList.add('stcr-cold');
                dot = '⏱';
                const mins = Math.max(1, Math.round(elapsedSec / 60));
                const agoTag = mins >= 60 ? `${Math.floor(mins / 60)}h+` : `${mins}m`;
                mainText = '00:00';
                subText = `已过${agoTag}`;
                chip.title = `保活倒计时 00:00（已闲置 ${fmtDuration(elapsedSec)}）· 发下一楼后重新开始 ${fmtCountdownMMSS(estTtl)} 实时倒计时（点击打开面板）`;
            }

            chip.innerHTML = `
                <span class="stcr-chip-close" data-stcr-close="1" title="关闭浮标（可在扩展面板重新开启）">×</span>
                <div class="stcr-tile-main"><span style="font-size:9px;">${dot}</span><span>${mainText}</span></div>
                <div class="stcr-tile-sub">${subText}</div>
            `;
            updateWarmthBarLive(settings, estTtl);
        } catch (err) {
            pushDebugLog('chip_err', err?.message || String(err));
        }
    }

    function updateWarmthBarLive(settings, estTtlOverride) {
        const elWarmth = document.getElementById('stcr-warmth-status');
        if (!elWarmth) return;
        const st = settings?.stats || {};
        const maxHit = st.observedMaxHitGapSec ? fmtDuration(st.observedMaxHitGapSec) : '待实测';
        const minMiss = st.observedMinTimeoutMissGapSec ? fmtDuration(st.observedMinTimeoutMissGapSec) : '待实测';
        const estTtl = estTtlOverride || runtime.lastTurnTtlSec || 300;
        if (!runtime.lastTurnFinishedAt) {
            elWarmth.innerHTML = `
                <div><b>⏱ 保活倒计时：</b><b>${fmtCountdownMMSS(estTtl)}</b>（待发送第 1 楼开始计时）</div>
                <div style="opacity:0.8;">自校准记录：最长成功命中间隔 <b>${maxHit}</b> ｜ 最短超时淘汰间隔 <b>${minMiss}</b></div>
            `;
            return;
        }
        const elapsedSec = Math.max(0, Math.floor((Date.now() - runtime.lastTurnFinishedAt) / 1000));
        const remainSec = Math.max(0, estTtl - elapsedSec);
        const timerBadge = remainSec > 0
            ? `<b class="stcr-green">${remainSec <= 80 ? '🟡' : '🟢'} ${fmtCountdownMMSS(remainSec)}</b>（距上楼 ${fmtDuration(elapsedSec)}）`
            : `<b>⚪ 00:00 已过保活期</b>（距上楼 ${fmtDuration(elapsedSec)} · 发新消息重开 ${fmtCountdownMMSS(estTtl)} 倒计时）`;
        elWarmth.innerHTML = `
            <div><b>⏱ 保活倒计时：</b>${timerBadge}</div>
            <div style="opacity:0.8;">自校准记录：最长成功命中间隔 <b>${maxHit}</b> ｜ 最短超时淘汰间隔 <b>${minMiss}</b></div>
        `;
    }

    function updateDashboardUI() {
        const settings = getSettings();
        const st = settings.stats;
        const oai = getCtx()?.chatCompletionSettings;

        const hideMoney = Boolean(settings.hideMoneyMode);
        const elZenBar = document.getElementById('stcr-zen-bar');
        const elZenChk = document.getElementById('stcr-opt-hidemoney');
        if (elZenBar) elZenBar.classList.toggle('stcr-zen-on', hideMoney);
        if (elZenChk && elZenChk.checked !== hideMoney) elZenChk.checked = hideMoney;

        const elLblLeft = document.getElementById('stcr-kpi-lbl-left');
        const elLblRight = document.getElementById('stcr-kpi-lbl-right');
        const elTodayCost = document.getElementById('stcr-kpi-today-cost');
        const elTodaySave = document.getElementById('stcr-kpi-today-save');
        const elSubRightWrap = document.getElementById('stcr-sub-right-wrap');
        const elHitRate = document.getElementById('stcr-kpi-hit-rate');
        const elHealth = document.getElementById('stcr-health-strip');
        const elBalCard = document.getElementById('stcr-balance-card');
        const elBalVal = document.getElementById('stcr-bal-val');
        const elBalSub = document.getElementById('stcr-bal-sub');
        const elStreamWarn = document.getElementById('stcr-stream-warn');
        const elWarmth = document.getElementById('stcr-warmth-status');
        const elLockCard = document.getElementById('stcr-lock-card');
        const elCompare = document.getElementById('stcr-compare-card');
        const elLastDiag = document.getElementById('stcr-last-diag');
        const elRateBadge = document.getElementById('stcr-model-rate-info');
        const elBtnAdv = document.getElementById('stcr-btn-adv');
        const elBtnCopy = document.getElementById('stcr-btn-copy');

        const latestMain = getLatestMainRecord(settings);
        const totalPct = st.totalTurns > 0 ? ((st.totalHitTurns / st.totalTurns) * 100).toFixed(0) : '0';
        const todayPct = st.todayTurns > 0 ? ((st.todayHitTurns / st.todayTurns) * 100).toFixed(0) : '0';

        if (hideMoney) {
            if (elLblLeft) elLblLeft.textContent = '今日有效命中';
            if (elLblRight) elLblRight.textContent = '最近一楼状态';
            if (elTodayCost) {
                elTodayCost.textContent = `${todayPct}% (${st.todayHitTurns}/${st.todayTurns})`;
                elTodayCost.className = 'stcr-kpi-val stcr-green';
            }
            if (elTodaySave) {
                elTodaySave.textContent = latestMain
                    ? `缓存 ${latestMain.hitPct.toFixed(0)}% · ${latestMain.thoughtsTokens <= 10 ? '🔒已锁' : `思考${latestMain.thoughtsTokens}`}`
                    : '待发消息';
                elTodaySave.className = 'stcr-kpi-val stcr-green';
            }
            if (elHitRate) elHitRate.textContent = `${totalPct}% (${st.totalHitTurns}/${st.totalTurns})`;
            if (elSubRightWrap) elSubRightWrap.innerHTML = `<span class="stcr-green">🌿 已隐藏全部金额</span>`;
            if (elBtnAdv) elBtnAdv.textContent = '📊 逐楼 Token 分布图';
            if (elBtnCopy) elBtnCopy.textContent = '📋 复制缓存体检摘要';
        } else {
            if (elLblLeft) elLblLeft.textContent = '今日估算实付';
            if (elLblRight) elLblRight.textContent = '今日缓存已省';
            if (elTodayCost) {
                elTodayCost.textContent = fmtRmbUsd(st.todayUsd, settings, 2);
                elTodayCost.className = 'stcr-kpi-val stcr-gold';
            }
            if (elTodaySave) {
                elTodaySave.textContent = fmtRmbUsd(st.todaySavedUsd, settings, 2);
                elTodaySave.className = 'stcr-kpi-val stcr-green';
            }
            if (elHitRate) elHitRate.textContent = `${totalPct}% (${st.totalHitTurns}/${st.totalTurns})`;
            if (elSubRightWrap) elSubRightWrap.innerHTML = `累计已省：<b class="stcr-green" id="stcr-kpi-total-save">${fmtRmbUsd(st.totalSavedUsd, settings, 2)}</b>`;
            if (elBtnAdv) elBtnAdv.textContent = '📊 逐楼费用拆分图';
            if (elBtnCopy) elBtnCopy.textContent = '📋 复制省钱战报';
        }

        if (elBalCard) {
            elBalCard.style.display = hideMoney ? 'none' : '';
        }
        if (!hideMoney && elBalCard && elBalVal && elBalSub) {
            if (settings.balanceEnabled && typeof settings.balanceUsd === 'number' && Number.isFinite(settings.balanceUsd)) {
                const rem = settings.balanceUsd;
                const spent = typeof settings.balanceInitUsd === 'number' ? Math.max(0, settings.balanceInitUsd - rem) : 0;
                const rmb = rem * Number(settings.usdToRmb || 6.68);
                elBalVal.textContent = `$${rem.toFixed(3)} (¥${rmb.toFixed(2)})`;
                elBalSub.textContent = `自 $${Number(settings.balanceInitUsd || rem).toFixed(2)} 起已扣 $${spent.toFixed(3)}`;
                elBalCard.classList.toggle('stcr-bal-low', rem < 1.0 && rem >= 0.3);
                elBalCard.classList.toggle('stcr-bal-crit', rem < 0.3);
            } else {
                elBalVal.textContent = '未设置';
                elBalSub.textContent = '填入当前 API 余额 ($) 后每楼自动精准倒扣';
                elBalCard.classList.remove('stcr-bal-low', 'stcr-bal-crit');
            }
        }

        if (elHealth) {
            const recent = (settings.history || []).filter(r => r && r.isMainChatCall !== false).slice(0, 10).reverse();
            const blocks = [];
            for (let i = 0; i < 10; i++) {
                const r = recent[i];
                if (!r) {
                    blocks.push(`<span class="stcr-hb" title="暂无"></span>`);
                } else {
                    const cls = r.hitPct >= 70 ? 'stcr-hb-good' : r.hitPct >= 20 ? 'stcr-hb-mid' : 'stcr-hb-bad';
                    const tipExtra = hideMoney ? `思考 ${r.thoughtsTokens} tok` : fmtRmbUsd(getTurnUsd(r, settings), settings, 2);
                    blocks.push(`<span class="stcr-hb ${cls}" title="${escapeHtml(r.model)} · 缓存 ${r.hitPct}% · ${tipExtra}"></span>`);
                }
            }
            elHealth.title = hideMoney ? '点击打开「逐楼 Token 分布与缓存命中视图」' : '点击打开「高级视图：逐楼 Token 分布与费用拆分」';
            elHealth.innerHTML = `<span><b>📶 近10楼缓存健康</b> <span style="opacity:0.65;font-size:10.5px;">${hideMoney ? '点看分布图 ↗' : '点看拆分图 ↗'}</span></span><span class="stcr-health-blocks">${blocks.join('')}</span>`;
        }

        const activeModelNow = getActiveModelName() || runtime.lastRecord?.model || 'gemini-4-argon';
        const activeSrcNow = getActiveSourceName();
        const isG4Now = isGemini4ThinkingModel(activeModelNow);
        const isGeminiNow = isGeminiModel(activeModelNow, activeSrcNow);

        if (elStreamWarn) {
            if (settings.geminiOnlyMode && !isGeminiNow) {
                elStreamWarn.style.display = 'block';
                elStreamWarn.textContent = `○ 已开启「仅对 Gemini 模型启用」：当前模型（${activeModelNow || activeSrcNow}）非 Gemini，账单雷达已自动静默，切回 Gemini 自动恢复。`;
            } else if (oai && oai.stream_openai === false) {
                elStreamWarn.style.display = 'block';
                elStreamWarn.textContent = '⚠️ 当前「流式传输」已关闭：酒馆后端在非流式下会丢弃 Google/Claude 的 usage 字段，请开启流式以显示实时账单。';
            } else if (runtime.noUsageStreak >= 2) {
                elStreamWarn.style.display = 'block';
                elStreamWarn.textContent = '⚠️ 连续多轮未收到接口返回的 usage 数据：部分中转站未转发缓存/用量字段，或需开启流式传输。';
            } else {
                elStreamWarn.style.display = 'none';
            }
        }

        if (elRateBadge) {
            const p = getPricing(activeModelNow, 0, settings, activeSrcNow);
            const multInput = document.getElementById('stcr-opt-mult');
            if (multInput && document.activeElement !== multInput && Number(multInput.value) !== p.mult) {
                multInput.value = p.mult;
            }
            const multNote = p.mult !== 1 ? ` · 当前渠道(${activeSrcNow})倍率×${p.mult}` : ` · 渠道 ${activeSrcNow} (×1.0)`;
            const reasonNote = isExplicitReasoningModel(activeModelNow) ? ' · 推理模型自动免报思考警报' : '';
            elRateBadge.textContent = hideMoney
                ? `当前模型：${p.label}（渠道 ${activeSrcNow}${reasonNote} · 纯看缓存模式已隐藏价格）`
                : `当前模型：${p.label}（输入 $${p.inRate.toFixed(2)} / 缓存 $${p.cacheRate.toFixed(3)} / 输出 $${p.outRate.toFixed(2)} 每百万tok${multNote}${reasonNote}）`;
        }

        if (elLockCard) {
            const isActiveLock = Boolean(settings.autoOkLock && isG4Now);
            const isStandbyLock = Boolean(settings.autoOkLock && !isG4Now);
            elLockCard.classList.toggle('stcr-lock-off', !settings.autoOkLock);
            elLockCard.classList.toggle('stcr-lock-standby', isStandbyLock);
            const stateEl = document.getElementById('stcr-oklock-state');
            if (stateEl) {
                if (isActiveLock) {
                    stateEl.className = 'stcr-auto-badge stcr-badge-on';
                    stateEl.textContent = '● 当前模型生效中';
                } else if (isStandbyLock) {
                    stateEl.className = 'stcr-auto-badge stcr-badge-standby';
                    stateEl.textContent = '○ 非 Gemini 4 · 自动待机';
                } else {
                    stateEl.className = 'stcr-auto-badge stcr-badge-off';
                    stateEl.textContent = '○ 已关闭';
                }
            }
        }
        if (elWarmth) {
            updateWarmthBarLive(settings);
        }
        if (elCompare) {
            if (hideMoney) {
                elCompare.style.display = 'none';
            } else {
                const activeTier = getModelTierLabel(activeModelNow, settings, activeSrcNow);
                const opt = (latestMain && getModelTierLabel(latestMain.model, settings, latestMain.source || '') === activeTier && latestMain.hitPct >= 60)
                    ? latestMain
                    : (st.optimizedByModel?.[activeTier] || (st.optimizedTurn && getModelTierLabel(st.optimizedTurn.model, settings) === activeTier ? st.optimizedTurn : null));
                const matchedBase = opt ? findCompatibleSameModelBaseline(opt, settings) : null;
                const base = matchedBase?.base || null;
                const baseUsd = getTurnUsd(base, settings);
                const optUsd = getTurnUsd(opt, settings);
                if (base && opt && baseUsd > optUsd + 0.008) {
                    const dropPct = Math.round(((baseUsd - optUsd) / baseUsd) * 100);
                    const baseTime = base.totalMs ? `<div style="font-size:11px;opacity:0.75;">⏱ 首字 ${fmtSec(base.ttftMs)} / 共 ${fmtSec(base.totalMs)}</div>` : '';
                    const optTime = opt.totalMs ? `<div style="font-size:11px;opacity:0.85;">⏱ 首字 ${fmtSec(opt.ttftMs)} / 共 ${fmtSec(opt.totalMs)}</div>` : '';
                    elCompare.style.display = 'block';
                    elCompare.innerHTML = `
                        <div><b>📊 同模型优化对比（${escapeHtml(activeTier)}）</b> <span class="stcr-accent-good" style="font-weight:700;">单楼直降 ${dropPct}%</span></div>
                        <div class="stcr-compare-grid">
                            <div class="stcr-compare-col">
                                <div style="opacity:0.72;font-size:11px;">优化前（基线楼）</div>
                                <div><b>${fmtRmbUsd(baseUsd, settings, 2)}</b> / 楼</div>
                                <div style="font-size:11px;opacity:0.82;">缓存 ${base.hitPct}% · 思考 ${base.thoughtsTokens}</div>
                                ${baseTime}
                            </div>
                            <div class="stcr-compare-arrow">→</div>
                            <div class="stcr-compare-col">
                                <div class="stcr-accent-good" style="font-size:11px;font-weight:700;">优化后（命中楼）</div>
                                <div class="stcr-accent-good"><b>${fmtRmbUsd(optUsd, settings, 2)}</b> / 楼</div>
                                <div style="font-size:11px;opacity:0.86;">缓存 ${opt.hitPct}% · 思考 ${opt.thoughtsTokens}</div>
                                ${optTime}
                            </div>
                        </div>
                    `;
                } else {
                    const last = latestMain;
                    const lastUsd = getTurnUsd(last, settings);
                    const lastSavedUsd = getTurnSavedUsd(last, settings, lastUsd);
                    if (last && lastSavedUsd > 0.008) {
                        const fullUsd = lastUsd + lastSavedUsd;
                        const dropPct = Math.round((lastSavedUsd / fullUsd) * 100);
                        elCompare.style.display = 'block';
                        elCompare.innerHTML = `
                            <div><b>📊 本楼省钱对比</b> <span class="stcr-accent-good" style="font-weight:700;">立省 ${dropPct}% (${fmtRmbUsd(lastSavedUsd, settings, 2)})</span></div>
                            <div style="margin-top:3px;opacity:0.88;">无缓存原价 ${fmtRmbUsd(fullUsd, settings, 2)} → 实付 <b>${fmtRmbUsd(lastUsd, settings, 2)}</b>（缓存 ${last.hitPct}% · 思考 ${last.thoughtsTokens} tok）</div>
                        `;
                    } else {
                        elCompare.style.display = 'none';
                    }
                }
            }
        }
        if (elLastDiag) {
            const last = latestMain;
            if (last && last.diag) {
                const icon = last.diag.code === 'HIT' ? '✅' : '🔍';
                const showDiagBtn = last.diag.code !== 'HIT' && last.diag.code !== 'BELOW_MIN';
                elLastDiag.innerHTML = `
                    <div><b>${icon} 最近一楼诊断（${escapeHtml(last.model)}）：</b>${escapeHtml(last.diag.reason)}</div>
                    ${last.diag.fixTip ? `<div class="stcr-tip-line">💡 ${escapeHtml(last.diag.fixTip)}</div>` : ''}
                    ${buildCostBreakdownHtml(last, settings)}
                    ${showDiagBtn ? `<div class="stcr-cta-row"><button type="button" class="stcr-inline-cta stcr-cta-blue" id="stcr-btn-copy-last-diag">🤖 复制本楼 AI 排障诊断包</button></div>` : ''}
                `;
                document.getElementById('stcr-btn-copy-last-diag')?.addEventListener('click', () => {
                    const txt = buildAgentDebugPrompt(last, getSettings());
                    copyTextReliable(txt, '已复制本楼 AI 排障诊断包！');
                });
            } else {
                elLastDiag.innerHTML = `<div style="opacity:0.78;">🔍 尚未收到新回复记录：历史旧回复不含缓存统计，<b>发送下一条新消息后</b>，每条 AI 回复正文下方会自动显示「${hideMoney ? '缓存状态胶囊' : '账单胶囊'}」。</div>`;
            }
        }
    }

    // =========================================================================
    // Advanced View Modal: Per-Turn Token & Cost Breakdown (v1.5.0)
    // =========================================================================
    function getActivePresetCharStats() {
        const ctx = getCtx();
        const oai = ctx?.chatCompletionSettings;
        let preChars = 0;
        let postChars = 0;
        let wbChars = 0;
        if (oai && Array.isArray(oai.prompts)) {
            const pmap = {};
            for (const p of oai.prompts) {
                if (p && p.identifier) pmap[p.identifier] = p;
            }
            const { order } = resolveActivePromptOrder(oai);
            let seenChat = false;
            for (const it of order) {
                if (!it || !it.enabled) continue;
                if (it.identifier === 'chatHistory') { seenChat = true; continue; }
                const pr = pmap[it.identifier];
                if (!pr || pr.marker || pr.injection_position === 1) continue;
                const len = String(pr.content || '').length;
                if (!seenChat) preChars += len;
                else postChars += len;
            }
        }
        try {
            const ch = ctx?.characters?.[ctx?.characterId];
            const cb = ch?.data?.character_book?.entries;
            const list = Array.isArray(cb) ? cb : (cb && typeof cb === 'object' ? Object.values(cb) : []);
            for (const e of list) {
                if (e && e.enabled !== false && e.disable !== true && e.constant) {
                    wbChars += String(e.content || '').length;
                }
            }
        } catch {}
        return { preChars, postChars, wbChars };
    }

    function collectAdvancedTurns() {
        const ctx = getCtx();
        const chat = Array.isArray(ctx?.chat) ? ctx.chat : [];
        const fromChat = [];
        for (let i = 0; i < chat.length; i++) {
            const m = chat[i];
            const rec = m?.extra?.cacheRadar;
            if (!rec || rec.isMainChatCall === false) continue;
            fromChat.push({
                floor: i,
                label: m.is_user ? `#${i}⚠` : `#${i}`,
                rec,
                mes: m.is_user ? '' : String(m.mes || ''),
                reasoning: m.is_user ? '' : String(m.extra?.reasoning || ''),
            });
        }
        if (fromChat.length > 0) {
            return fromChat.slice(-20);
        }
        const hist = (getSettings().history || [])
            .filter(r => r && r.isMainChatCall !== false)
            .slice(0, 20)
            .reverse();
        return hist.map((rec, idx) => ({
            floor: null,
            label: `T${idx + 1}`,
            rec,
            mes: '',
            reasoning: '',
        }));
    }

    function estimateTurnAnatomy(turn, settings) {
        const rec = turn.rec;
        const rate = Number(settings.usdToRmb || 6.68);
        const pricing = getPricing(rec.model, rec.promptTokens, settings, rec.source || '');
        const bt = computeBillableTokens(rec);

        const cacheRmb = (bt.cachedTokens * pricing.cacheRate / 1e6) * rate;
        const uncachedRmb = ((bt.uncachedTokens * pricing.inRate + bt.cacheCreateTokens * pricing.inRate * 1.25) / 1e6) * rate;
        const outRmb = (bt.visibleOutputTokens * pricing.outRate / 1e6) * rate;
        const thinkRmb = (bt.thoughtsTokens * pricing.outRate / 1e6) * rate;
        const totalRmb = Math.max(0.0001, cacheRmb + uncachedRmb + outRmb + thinkRmb);
        const totalTok = Math.max(1, bt.promptTokens + bt.visibleOutputTokens + bt.thoughtsTokens);

        const presetStats = getActivePresetCharStats();
        const m = rec.diagMeta || {};

        // Exact proportional allocation of promptTokens across [前置系统+世界书] -> [历史聊天] -> [后置规则]
        const sysChars = Math.max(0, Number(m.currSysLen || (presetStats.preChars + presetStats.wbChars) || 0));
        const postChars = Math.max(0, Number(m.tailSysChars || presetStats.postChars || 0));
        const chatChars = Math.max(0, Number(m.chatBodyChars || 0));
        const sumCharsInput = sysChars + chatChars + postChars;

        let totalSysTok = 0;
        let totalPostTok = 0;
        let totalChatTok = 0;
        if (sumCharsInput > 0) {
            totalSysTok = Math.min(bt.promptTokens, Math.round(bt.promptTokens * (sysChars / sumCharsInput)));
            totalPostTok = Math.min(bt.promptTokens - totalSysTok, Math.round(bt.promptTokens * (postChars / sumCharsInput)));
            totalChatTok = Math.max(0, bt.promptTokens - totalSysTok - totalPostTok);
        } else {
            totalChatTok = bt.promptTokens;
        }

        // Prefix cache always fills strictly from front to back: [Sys] -> [Chat] -> [Post]
        const cachedSysTok = Math.min(bt.cachedTokens, totalSysTok);
        const cachedHistTok = Math.max(0, bt.cachedTokens - cachedSysTok);

        const uncachedSysTok = Math.max(0, totalSysTok - cachedSysTok);
        const remUncachedAfterSys = Math.max(0, bt.uncachedTokens - uncachedSysTok);
        const estPostTok = Math.min(remUncachedAfterSys, totalPostTok);
        const uncachedNewTok = Math.max(0, remUncachedAfterSys - estPostTok);

        // Output split: visible CoT (<blend>/<thinking>/<thought>/<cot>/reasoning) vs body (<content>) vs trailing menu/options
        const mes = turn.mes || '';
        const reasoning = turn.reasoning || '';
        let outBodyTok = bt.visibleOutputTokens;
        let outCotTok = 0;
        let outMenuTok = 0;
        if (mes.length > 0 || reasoning.length > 0) {
            const cotTagMatch = !reasoning
                ? mes.match(/<(?:blend|thinking|thought|cot)>([\s\S]*?)<\/(?:blend|thinking|thought|cot)>|```(?:thinking|thought|cot)[\s\S]*?```/i)
                : null;
            const cotChars = reasoning ? reasoning.length : (cotTagMatch ? cotTagMatch[0].length : 0);
            const strippedNoCot = cotTagMatch ? mes.replace(cotTagMatch[0], '') : mes;
            const contentMatch = strippedNoCot.match(/<content>([\s\S]*?)<\/content>/i);
            const bodyChars = contentMatch ? contentMatch[0].length : strippedNoCot.length;
            const menuChars = contentMatch ? Math.max(0, strippedNoCot.length - contentMatch[0].length) : 0;
            const sumChars = Math.max(1, cotChars + bodyChars + menuChars);
            outCotTok = Math.round(bt.visibleOutputTokens * (cotChars / sumChars));
            outMenuTok = Math.round(bt.visibleOutputTokens * (menuChars / sumChars));
            outBodyTok = Math.max(0, bt.visibleOutputTokens - outCotTok - outMenuTok);
        }

        const rmbOf = (tok, perM) => (tok * perM / 1e6) * rate;
        return {
            pricing,
            bt,
            totalTok,
            totalRmb,
            cacheRmb,
            uncachedRmb,
            outRmb,
            thinkRmb,
            savedRmb: Number(rec.savedUsd || 0) * rate,
            cachedSysTok,
            cachedHistTok,
            uncachedSysTok,
            estPostTok,
            uncachedNewTok,
            outBodyTok,
            outCotTok,
            outMenuTok,
            rmbOf,
        };
    }

    function ensureAdvancedModal() {
        let overlay = document.getElementById('stcr-adv-overlay');
        if (overlay) return overlay;
        overlay = document.createElement('div');
        overlay.id = 'stcr-adv-overlay';
        overlay.innerHTML = `
            <div class="stcr-adv-modal" role="dialog" aria-label="Token 分布与费用拆分高级视图">
                <div class="stcr-adv-topbar">
                    <div>
                        <div class="stcr-adv-title">📊 高级视图 · 每条请求 Token 分布与费用拆分</div>
                        <div class="stcr-adv-csub" id="stcr-adv-meta">纯本地实测统计</div>
                    </div>
                    <button type="button" class="stcr-adv-close" id="stcr-adv-close" title="关闭">×</button>
                </div>
                <div id="stcr-adv-body"></div>
            </div>
        `;
        overlay.addEventListener('click', (e) => {
            if (e.target === overlay) overlay.classList.remove('stcr-open');
        });
        overlay.querySelector('#stcr-adv-close')?.addEventListener('click', () => {
            overlay.classList.remove('stcr-open');
        });
        document.body.appendChild(overlay);
        return overlay;
    }

    function openAdvancedView(focusFloor = null, focusTs = null) {
        const overlay = ensureAdvancedModal();
        const turns = collectAdvancedTurns();
        const body = overlay.querySelector('#stcr-adv-body');
        const metaEl = overlay.querySelector('#stcr-adv-meta');
        if (!body) return;

        if (!turns.length) {
            if (metaEl) metaEl.textContent = '暂无已记录的主对话账单';
            body.innerHTML = `<div class="stcr-adv-card" style="text-align:center;padding:24px 12px;color:#94a3b8;">发送 1 条新消息后，这里会自动展示每条请求的 Token 分布与费用拆分图。</div>`;
            overlay.classList.add('stcr-open');
            return;
        }

        let selectedIdx = turns.length - 1;
        if (typeof focusFloor === 'number') {
            const fi = turns.findIndex(t => t.floor === focusFloor);
            if (fi >= 0) selectedIdx = fi;
        } else if (focusTs) {
            const ti = turns.findIndex(t => t.rec.ts === focusTs);
            if (ti >= 0) selectedIdx = ti;
        }
        let chartMode = 'tok'; // 'tok' | 'rmb'

        function renderAll() {
            const settings = getSettings();
            const hideMoney = Boolean(settings.hideMoneyMode);
            if (hideMoney) chartMode = 'tok';
            const selTurn = turns[selectedIdx];
            const a = estimateTurnAnatomy(selTurn, settings);
            const rec = selTurn.rec;
            const titleEl = overlay.querySelector('.stcr-adv-title');
            if (titleEl) {
                titleEl.textContent = hideMoney
                    ? '📊 高级视图 · 每条请求 Token 结构与缓存命中分布'
                    : '📊 高级视图 · 每条请求 Token 分布与费用拆分';
            }
            if (metaEl) {
                metaEl.textContent = hideMoney
                    ? `当前聊天已采集 ${turns.length} 轮主对话 · 模型 ${rec.model} · 🌿 纯看缓存模式`
                    : `当前聊天已采集 ${turns.length} 轮主对话 · 模型 ${rec.model} · 汇率 ${settings.usdToRmb}`;
            }

            const pTokC = (a.bt.cachedTokens / a.totalTok * 100);
            const pTokU = (a.bt.uncachedTokens / a.totalTok * 100);
            const pTokVisOut = (a.bt.visibleOutputTokens / a.totalTok * 100);
            const pTokThink = (a.bt.thoughtsTokens / a.totalTok * 100);
            const inHitPct = a.bt.promptTokens > 0 ? (a.bt.cachedTokens / a.bt.promptTokens * 100) : 0;
            const inMissPct = a.bt.promptTokens > 0 ? (a.bt.uncachedTokens / a.bt.promptTokens * 100) : 0;
            const pRmbC = (a.cacheRmb / a.totalRmb * 100);
            const pRmbU = (a.uncachedRmb / a.totalRmb * 100);
            const pRmbO = ((a.outRmb + a.thinkRmb) / a.totalRmb * 100);

            const maxRowTok = Math.max(1, a.cachedHistTok, a.cachedSysTok, a.uncachedSysTok, a.estPostTok, a.uncachedNewTok, a.outBodyTok, a.outCotTok);
            const barRow = (color, name, tok, rmb) => `
                <div class="stcr-adv-row">
                    <div class="stcr-adv-rname"><span class="stcr-adv-dot" style="background:${color}"></span>${escapeHtml(name)}</div>
                    <div class="stcr-adv-mtrack"><div class="stcr-adv-mfill" style="width:${Math.max(1, (tok / maxRowTok) * 100).toFixed(1)}%;background:${color}"></div></div>
                    <div class="stcr-adv-rnum">${tok.toLocaleString()}${hideMoney ? ' tok' : ` <span class="stcr-adv-rcost">¥${rmb.toFixed(3)}</span>`}</div>
                </div>`;

            // Build per-turn stacked bars
            const turnCalc = turns.map(t => estimateTurnAnatomy(t, settings));
            const maxBarVal = chartMode === 'tok'
                ? Math.max(10000, ...turnCalc.map(x => x.totalTok)) * 1.08
                : Math.max(0.5, ...turnCalc.map(x => x.totalRmb)) * 1.12;
            const yLabels = chartMode === 'tok'
                ? [Math.round(maxBarVal / 1000) + 'K', Math.round(maxBarVal * 0.66 / 1000) + 'K', Math.round(maxBarVal * 0.33 / 1000) + 'K', '0']
                : ['¥' + maxBarVal.toFixed(1), '¥' + (maxBarVal * 0.66).toFixed(1), '¥' + (maxBarVal * 0.33).toFixed(1), '¥0'];

            const colsHtml = turns.map((t, idx) => {
                const x = turnCalc[idx];
                const vC = chartMode === 'tok' ? x.bt.cachedTokens : x.cacheRmb;
                const vU = chartMode === 'tok' ? x.bt.uncachedTokens : x.uncachedRmb;
                const vO = chartMode === 'tok' ? (x.bt.visibleOutputTokens + x.bt.thoughtsTokens) : (x.outRmb + x.thinkRmb);
                const sum = vC + vU + vO;
                const hTotal = Math.max(4, Math.round((sum / maxBarVal) * 144));
                const hC = sum > 0 ? Math.round((vC / sum) * hTotal) : 0;
                const hU = sum > 0 ? Math.round((vU / sum) * hTotal) : 0;
                const hO = Math.max(2, hTotal - hC - hU);
                const topTxt = chartMode === 'tok' ? Math.round(x.totalTok / 1000) + 'k' : ('¥' + x.totalRmb.toFixed(1));
                return `
                    <div class="stcr-adv-col ${idx === selectedIdx ? 'stcr-sel' : ''}" data-stcr-col="${idx}">
                        <div class="stcr-adv-toplbl">${topTxt}</div>
                        <div class="stcr-adv-stack" style="height:${hTotal}px">
                            ${hC > 0 ? `<div style="height:${hC}px;background:#10b981;"></div>` : ''}
                            ${hU > 0 ? `<div style="height:${hU}px;background:#f59e0b;"></div>` : ''}
                            ${hO > 0 ? `<div style="height:${hO}px;background:#8b5cf6;"></div>` : ''}
                        </div>
                        <div class="stcr-adv-xlbl">${escapeHtml(t.label.replace('#', ''))}</div>
                    </div>`;
            }).join('');

            const diagTag = rec.diag?.shortTag || (rec.hitPct >= 75 ? '健康命中' : (rec.hitPct > 0 ? '部分命中' : '未命中'));
            const rmbCompareTrackHtml = hideMoney ? '' : `
                    <div class="stcr-adv-dual-lbl"><span><b>按真实花费</b>（¥${a.totalRmb.toFixed(2)}）</span><span class="stcr-adv-csub">输出单价通常为缓存的 100 倍</span></div>
                    <div class="stcr-adv-track">
                        ${pRmbC > 0 ? `<div class="stcr-adv-seg" style="width:${pRmbC.toFixed(1)}%;background:#10b981;">${pRmbC >= 10 ? `${pRmbC.toFixed(1)}%` : ''}</div>` : ''}
                        ${pRmbU > 0 ? `<div class="stcr-adv-seg" style="width:${pRmbU.toFixed(1)}%;background:#f59e0b;">${pRmbU >= 14 ? `未命中 ${pRmbU.toFixed(1)}%` : ''}</div>` : ''}
                        ${pRmbO > 0 ? `<div class="stcr-adv-seg" style="width:${pRmbO.toFixed(1)}%;background:#8b5cf6;">${pRmbO >= 16 ? `输出 ${pRmbO.toFixed(1)}% (¥${(a.outRmb + a.thinkRmb).toFixed(2)})` : ''}</div>` : ''}
                    </div>`;

            body.innerHTML = `
                <div class="stcr-adv-card">
                    <div class="stcr-adv-chead">
                        <div class="stcr-adv-ctitle">选中楼层（${escapeHtml(selTurn.label)}）${hideMoney ? 'Token 结构与缓存命中占比' : 'Token 占比 vs 费用占比反差'}</div>
                        <div class="stcr-adv-csub">总计 ${a.totalTok.toLocaleString()} tok${hideMoney ? ` · 命中 ${rec.hitPct}%` : ` · 实付 ¥${a.totalRmb.toFixed(2)}${a.savedRmb >= 0.01 ? `（省 ¥${a.savedRmb.toFixed(2)}）` : ''}`}</div>
                    </div>
                    <div class="stcr-adv-kpis">
                        <div class="stcr-adv-kpi"><div class="stcr-adv-kl">命中缓存输入</div><div class="stcr-adv-kv" style="color:#34d399;">${a.bt.cachedTokens.toLocaleString()}</div><div class="stcr-adv-ks">占输入 ${inHitPct.toFixed(1)}% · 全楼 ${pTokC.toFixed(1)}%${hideMoney ? '' : ` · ¥${a.cacheRmb.toFixed(2)}`}</div></div>
                        <div class="stcr-adv-kpi"><div class="stcr-adv-kl">未命中输入</div><div class="stcr-adv-kv" style="color:#fbbf24;">${a.bt.uncachedTokens.toLocaleString()}</div><div class="stcr-adv-ks">占输入 ${inMissPct.toFixed(1)}% · 全楼 ${pTokU.toFixed(1)}%${hideMoney ? '' : ` · ¥${a.uncachedRmb.toFixed(2)}`}</div></div>
                        <div class="stcr-adv-kpi"><div class="stcr-adv-kl">正文+思维链输出</div><div class="stcr-adv-kv" style="color:#a78bfa;">${a.bt.visibleOutputTokens.toLocaleString()}</div><div class="stcr-adv-ks">占全楼 ${pTokVisOut.toFixed(1)}%${hideMoney ? '' : ` · 花 ¥${a.outRmb.toFixed(2)}`}</div></div>
                        <div class="stcr-adv-kpi"><div class="stcr-adv-kl">原生隐藏思考</div><div class="stcr-adv-kv" style="color:#f87171;">${a.bt.thoughtsTokens.toLocaleString()}</div><div class="stcr-adv-ks">占全楼 ${pTokThink.toFixed(1)}% · ${hideMoney ? (a.bt.thoughtsTokens <= 10 ? '已压锁' : '建议加锁') : `¥${a.thinkRmb.toFixed(2)}`}</div></div>
                    </div>
                    <div class="stcr-adv-dual-lbl"><span><b>按全楼总 Token 数量</b>（输入+输出共 ${a.totalTok.toLocaleString()}）</span><span class="stcr-adv-csub">输入缓存命中率 ${inHitPct.toFixed(1)}%</span></div>
                    <div class="stcr-adv-track">
                        ${pTokC > 0 ? `<div class="stcr-adv-seg" style="width:${pTokC.toFixed(1)}%;background:#10b981;">${pTokC >= 14 ? `缓存占全楼 ${pTokC.toFixed(1)}%` : ''}</div>` : ''}
                        ${pTokU > 0 ? `<div class="stcr-adv-seg" style="width:${pTokU.toFixed(1)}%;background:#f59e0b;">${pTokU >= 12 ? `未命中 ${pTokU.toFixed(1)}%` : ''}</div>` : ''}
                        ${pTokVisOut > 0 ? `<div class="stcr-adv-seg" style="width:${pTokVisOut.toFixed(1)}%;background:#8b5cf6;">${pTokVisOut >= 10 ? `${pTokVisOut.toFixed(1)}%` : ''}</div>` : ''}
                        ${pTokThink > 0 ? `<div class="stcr-adv-seg" style="width:${pTokThink.toFixed(1)}%;background:#ef4444;">${pTokThink >= 10 ? `${pTokThink.toFixed(1)}%` : ''}</div>` : ''}
                    </div>
                    ${rmbCompareTrackHtml}
                </div>

                <div class="stcr-adv-card">
                    <div class="stcr-adv-chead">
                        <div class="stcr-adv-ctitle">单楼 Token 构成精细拆解（${escapeHtml(selTurn.label)}）</div>
                        <div class="stcr-adv-csub">基于实测用量与当前预设/对话结构估算</div>
                    </div>
                    ${a.bt.cachedTokens > 0 ? `
                    <div class="stcr-adv-sec"><span>🟢 命中前缀缓存区${hideMoney ? '' : `（$${a.pricing.cacheRate.toFixed(3)}/1M）`}</span><span>${a.bt.cachedTokens.toLocaleString()} tok${hideMoney ? '' : ` · ¥${a.cacheRmb.toFixed(2)}`}</span></div>
                    <div class="stcr-adv-rows">
                        ${a.cachedSysTok > 0 ? barRow('#0ea5e9', '前置系统+世界书', a.cachedSysTok, a.rmbOf(a.cachedSysTok, a.pricing.cacheRate)) : ''}
                        ${a.cachedHistTok > 0 ? barRow('#10b981', '已缓存历史+总结', a.cachedHistTok, a.rmbOf(a.cachedHistTok, a.pricing.cacheRate)) : ''}
                    </div>` : ''}
                    ${a.bt.uncachedTokens > 0 ? `
                    <div class="stcr-adv-sec"><span>🟡 未命中输入区${hideMoney ? '' : `（$${a.pricing.inRate.toFixed(2)}/1M）`}</span><span>${a.bt.uncachedTokens.toLocaleString()} tok${hideMoney ? '' : ` · ¥${a.uncachedRmb.toFixed(2)}`}</span></div>
                    <div class="stcr-adv-rows">
                        ${a.uncachedSysTok > 0 ? barRow('#ef4444', '前置系统+世界书（未命中重算）', a.uncachedSysTok, a.rmbOf(a.uncachedSysTok, a.pricing.inRate)) : ''}
                        ${a.uncachedNewTok > 0 ? barRow('#fb923c', a.bt.cachedTokens > 0 ? '本轮新增对话/未缓存历史' : '历史+本轮对话（未命中重算）', a.uncachedNewTok, a.rmbOf(a.uncachedNewTok, a.pricing.inRate)) : ''}
                        ${a.estPostTok > 0 ? barRow('#f59e0b', '后置未缓存规则', a.estPostTok, a.rmbOf(a.estPostTok, a.pricing.inRate)) : ''}
                    </div>` : ''}
                    <div class="stcr-adv-sec"><span>🟣 本楼输出区${hideMoney ? '' : `（$${a.pricing.outRate.toFixed(2)}/1M）`}</span><span>${(a.bt.visibleOutputTokens + a.bt.thoughtsTokens).toLocaleString()} tok${hideMoney ? '' : ` · ¥${(a.outRmb + a.thinkRmb).toFixed(2)}`}</span></div>
                    <div class="stcr-adv-rows">
                        ${barRow('#8b5cf6', '小说正文输出', a.outBodyTok, a.rmbOf(a.outBodyTok, a.pricing.outRate))}
                        ${a.outCotTok > 0 ? barRow('#ec4899', '外显思维链', a.outCotTok, a.rmbOf(a.outCotTok, a.pricing.outRate)) : ''}
                        ${a.outMenuTok > 0 ? barRow('#a855f7', '尾部菜单/其他', a.outMenuTok, a.rmbOf(a.outMenuTok, a.pricing.outRate)) : ''}
                        ${a.bt.thoughtsTokens > 0 ? barRow('#ef4444', '原生隐藏思考', a.bt.thoughtsTokens, a.thinkRmb) : ''}
                    </div>
                </div>

                <div class="stcr-adv-card">
                    <div class="stcr-adv-chead">
                        <div>
                            <div class="stcr-adv-ctitle">最近 ${turns.length} 条请求逐楼走势</div>
                            <div class="stcr-adv-csub">点击任意柱子切换上方拆解</div>
                        </div>
                        ${hideMoney ? '' : `
                        <div class="stcr-adv-tabs">
                            <button type="button" class="stcr-adv-tbtn ${chartMode === 'tok' ? 'stcr-active' : ''}" data-stcr-cmode="tok">Token 分布</button>
                            <button type="button" class="stcr-adv-tbtn ${chartMode === 'rmb' ? 'stcr-active' : ''}" data-stcr-cmode="rmb">实付费用 (¥)</button>
                        </div>`}
                    </div>
                    <div class="stcr-adv-chart">
                        <div class="stcr-adv-yaxis">${yLabels.map(l => `<span>${l}</span>`).join('')}</div>
                        ${colsHtml}
                    </div>
                    <div class="stcr-adv-detail">
                        <div>
                            <b>${escapeHtml(selTurn.label)}</b> · <span>${escapeHtml(diagTag)}</span>
                            <div class="stcr-adv-csub" style="margin-top:2px;">${escapeHtml(rec.diag?.reason || '')}</div>
                        </div>
                        <div style="text-align:right;font-family:ui-monospace,Menlo,Consolas,monospace;">
                            ${hideMoney
                                ? `<div style="font-size:14px;font-weight:800;color:#34d399;">命中 ${rec.hitPct}%</div><div class="stcr-adv-csub">${a.totalTok.toLocaleString()} tok</div>`
                                : `<div style="font-size:14px;font-weight:800;color:#fef08a;">¥${a.totalRmb.toFixed(2)}</div><div class="stcr-adv-csub">${a.savedRmb >= 0.01 ? `省 ¥${a.savedRmb.toFixed(2)}` : '未吃缓存'}</div>`}
                        </div>
                    </div>
                </div>
            `;

            body.querySelectorAll('[data-stcr-col]').forEach(el => {
                el.addEventListener('click', () => {
                    selectedIdx = Number(el.getAttribute('data-stcr-col')) || 0;
                    renderAll();
                });
            });
            body.querySelectorAll('[data-stcr-cmode]').forEach(btn => {
                btn.addEventListener('click', () => {
                    chartMode = btn.getAttribute('data-stcr-cmode') || 'tok';
                    renderAll();
                });
            });
        }

        renderAll();
        overlay.classList.add('stcr-open');
    }

    function mountUI() {
        ensureFloatingChipElement();

        const container = document.getElementById('extensions_settings2') || document.getElementById('extensions_settings');
        if (!container || document.getElementById('stcr-drawer')) return;

        const settings = getSettings();
        const html = `
        <div id="stcr-drawer" class="inline-drawer">
            <div class="inline-drawer-toggle inline-drawer-header">
                <b>⚡ 账单雷达 ST-CacheRadar</b>
                <div class="inline-drawer-icon fa-solid fa-circle-chevron-down down"></div>
            </div>
            <div class="inline-drawer-content stcr-panel">
                <div class="stcr-theme-bar">
                    <span class="stcr-theme-lbl">🎨 皮肤</span>
                    <div class="stcr-theme-pills">
                        <button type="button" class="stcr-theme-btn ${(settings.theme || 'emerald') === 'emerald' ? 'stcr-active' : ''}" data-theme="emerald">🌙 极夜</button>
                        <button type="button" class="stcr-theme-btn ${settings.theme === 'sakura' ? 'stcr-active' : ''}" data-theme="sakura">🌸 樱粉</button>
                        <button type="button" class="stcr-theme-btn ${settings.theme === 'matcha' ? 'stcr-active' : ''}" data-theme="matcha">🍵 抹茶</button>
                        <button type="button" class="stcr-theme-btn ${settings.theme === 'amethyst' ? 'stcr-active' : ''}" data-theme="amethyst">🔮 微醺紫</button>
                    </div>
                </div>
                <label class="stcr-zen-bar ${settings.hideMoneyMode ? 'stcr-zen-on' : ''}" id="stcr-zen-bar" for="stcr-opt-hidemoney">
                    <span><b>🌿 纯看缓存模式</b> <span style="opacity:0.78;font-size:11px;">隐藏全部金额与省钱数字 · 防看钱焦虑</span></span>
                    <input type="checkbox" id="stcr-opt-hidemoney" ${settings.hideMoneyMode ? 'checked' : ''} />
                </label>
                <div class="stcr-stream-warn" id="stcr-stream-warn" style="display:none;"></div>

                <!-- 1. Primary Hero Focus Card: Today's Spend vs Saved + Live Keepalive Strip -->
                <div class="stcr-focus-hero">
                    <div class="stcr-kpi-grid" style="margin-bottom:6px;">
                        <div class="stcr-kpi stcr-kpi-main"><div class="stcr-kpi-label" id="stcr-kpi-lbl-left">今日估算实付</div><div class="stcr-kpi-val stcr-gold" style="font-size:18px;" id="stcr-kpi-today-cost">¥0.00</div></div>
                        <div class="stcr-kpi stcr-kpi-main"><div class="stcr-kpi-label" id="stcr-kpi-lbl-right">今日缓存已省</div><div class="stcr-kpi-val stcr-green" style="font-size:18px;" id="stcr-kpi-today-save">¥0.00</div></div>
                    </div>
                    <div class="stcr-sub-kpis">
                        <span>有效命中：<b id="stcr-kpi-hit-rate">0%</b></span>
                        <span id="stcr-sub-right-wrap">累计已省：<b class="stcr-green" id="stcr-kpi-total-save">¥0.00</b></span>
                    </div>
                </div>

                <div class="stcr-health-strip" id="stcr-health-strip"></div>
                <div class="stcr-warmth-bar" id="stcr-warmth-status">⏱ 缓存保活监测：尚未发消息</div>

                <div class="stcr-lock-card ${settings.autoOkLock ? '' : 'stcr-lock-off'}" id="stcr-lock-card">
                    <div>
                        <div><b>🔒 跟随 Gemini 4 自动加「OK」思考锁</b><span id="stcr-oklock-state" class="stcr-auto-badge stcr-badge-off">○ 已关闭</span></div>
                        <div style="opacity:0.75;font-size:11px;">仅 G4 主对话锁 2 tok · 切其他模型自动静默 · 不改原预设</div>
                    </div>
                    <input type="checkbox" id="stcr-opt-oklock" ${settings.autoOkLock ? 'checked' : ''} />
                </div>

                <div class="stcr-last-diag" id="stcr-last-diag"></div>

                <!-- 2. High-Frequency Primary Actions -->
                <div class="stcr-actions" style="margin-bottom:8px;">
                    <button type="button" class="stcr-btn stcr-btn-primary" id="stcr-btn-adv" style="flex:1;">📊 逐楼费用拆分图</button>
                    <button type="button" class="stcr-btn stcr-btn-primary" id="stcr-btn-audit" style="flex:1;">🩺 踩坑体检 & 自查表</button>
                </div>
                <div class="stcr-audit-box" id="stcr-audit-box"></div>

                <!-- 3. Collapsible Secondary Tools, Balance & Preferences (Zero visual clutter!) -->
                <details class="stcr-more-fold" ${settings.balanceEnabled ? 'open' : ''}>
                    <summary class="stcr-more-summary">⚙️ 余额校准 · 对比战报 · 排障日志 · 更多设置</summary>
                    <div class="stcr-more-body">
                        <div class="stcr-balance-card" id="stcr-balance-card" style="margin-top:8px;">
                            <div class="stcr-bal-top">
                                <span><b>💳 预付余额倒扣</b></span>
                                <span class="stcr-bal-val" id="stcr-bal-val">未设置</span>
                            </div>
                            <div style="font-size:11px;opacity:0.78;margin-top:2px;" id="stcr-bal-sub">填入当前 API 余额 ($) 后每楼自动精准倒扣</div>
                            <div class="stcr-bal-controls">
                                <input type="number" step="0.01" min="0" id="stcr-bal-input" placeholder="如 4.76" value="${settings.balanceEnabled && typeof settings.balanceUsd === 'number' ? settings.balanceUsd.toFixed(2) : ''}" />
                                <button type="button" class="stcr-btn stcr-btn-primary" id="stcr-btn-bal-set" style="padding:3px 9px;font-size:11.5px;">校准余额 ($)</button>
                                <button type="button" class="stcr-btn" id="stcr-btn-bal-clear" style="padding:3px 8px;font-size:11.5px;">清除</button>
                            </div>
                        </div>

                        <div class="stcr-compare-card" id="stcr-compare-card" style="display:none;"></div>

                        <div class="stcr-actions" style="margin-bottom:8px;">
                            <button type="button" class="stcr-btn" id="stcr-btn-copy">📋 复制省钱战报</button>
                            <button type="button" class="stcr-btn" id="stcr-btn-logs">🪵 排障日志</button>
                            <button type="button" class="stcr-btn" id="stcr-btn-reset">🗑 清零统计</button>
                        </div>

                        <div class="stcr-log-box" id="stcr-log-box">
                            <div style="display:flex;justify-content:space-between;align-items:center;gap:6px;flex-wrap:wrap;">
                                <b>🪵 最近运行日志（已脱敏，不含聊天内容/密钥）</b>
                                <span style="display:inline-flex;gap:5px;">
                                    <button type="button" class="stcr-btn" id="stcr-btn-copy-logs" style="padding:3px 8px;font-size:11px;">📋 一键复制日志</button>
                                    <button type="button" class="stcr-btn" id="stcr-btn-refresh-logs" style="padding:3px 8px;font-size:11px;">刷新</button>
                                </span>
                            </div>
                            <pre class="stcr-log-pre" id="stcr-log-pre"></pre>
                        </div>

                        <div class="stcr-setting-row">
                            <label for="stcr-opt-enabled">启用账单雷达监控</label>
                            <input type="checkbox" id="stcr-opt-enabled" ${settings.enabled ? 'checked' : ''} />
                        </div>
                        <div class="stcr-setting-row">
                            <label for="stcr-opt-gemini-only" title="开启后仅在使用 Gemini 模型时监控和显示浮标，切到 Claude/DeepSeek/OpenAI 自动静默">仅对 Gemini 模型启用（切其他模型自动静默）</label>
                            <input type="checkbox" id="stcr-opt-gemini-only" ${settings.geminiOnlyMode ? 'checked' : ''} />
                        </div>
                        <div class="stcr-setting-row">
                            <label for="stcr-opt-pill">每条 AI 回复下方显示账单胶囊</label>
                            <input type="checkbox" id="stcr-opt-pill" ${settings.showMessagePill ? 'checked' : ''} />
                        </div>
                        <div class="stcr-setting-row">
                            <label for="stcr-opt-chip">显示角落「缓存保活倒计时」浮标</label>
                            <input type="checkbox" id="stcr-opt-chip" ${settings.showFloatingChip ? 'checked' : ''} />
                        </div>
                        <div class="stcr-setting-row">
                            <label for="stcr-opt-toast">隐藏思考偷跑 / 超200K 弹窗警报</label>
                            <input type="checkbox" id="stcr-opt-toast" ${settings.showAlertToast ? 'checked' : ''} />
                        </div>
                        <div class="stcr-setting-row">
                            <label for="stcr-opt-usd">人民币旁边同时显示美元（$）</label>
                            <input type="checkbox" id="stcr-opt-usd" ${settings.showUsd ? 'checked' : ''} />
                        </div>
                        <div class="stcr-setting-row">
                            <label for="stcr-opt-snippet" title="开启后复制的 AI 排障诊断包会附带 ~60 字差异原文，默认关闭防泄露隐私">排障诊断包附带差异原文片段（默认关）</label>
                            <input type="checkbox" id="stcr-opt-snippet" ${settings.includeDebugSnippet ? 'checked' : ''} />
                        </div>
                        <div class="stcr-setting-row">
                            <label for="stcr-opt-rate">汇率（USD → RMB）</label>
                            <input type="number" step="0.05" min="1" max="20" id="stcr-opt-rate" value="${settings.usdToRmb}" />
                        </div>
                        <div class="stcr-setting-row">
                            <label for="stcr-opt-mult" title="按当前 API 渠道独立记忆：官 API 保持 1.0，中转站渠道可单独设为 0.5 或 0.2">当前渠道价格倍率（官 API 为 1.0）</label>
                            <input type="number" step="0.05" min="0.05" max="10" id="stcr-opt-mult" value="${getEffectiveMultiplier(getActiveSourceName(), settings)}" />
                        </div>
                        <div id="stcr-model-rate-info" style="font-size:11px;opacity:0.72;margin-top:4px;line-height:1.45;"></div>
                    </div>
                </details>
                <div class="stcr-footer-brand">ST-CacheRadar v${VERSION} · Gemini 专精版 · ${AUTHOR}</div>
            </div>
        </div>`;

        jQuery(container).append(html);

        document.getElementById('stcr-btn-bal-set')?.addEventListener('click', () => {
            const inp = document.getElementById('stcr-bal-input');
            const v = parseFloat(inp?.value);
            if (!Number.isNaN(v) && v >= 0) {
                const s = getSettings();
                s.balanceEnabled = true;
                s.balanceUsd = Number(v.toFixed(6));
                s.balanceInitUsd = Number(v.toFixed(6));
                s.balanceUpdatedAt = Date.now();
                saveSettings();
                updateDashboardUI();
                pushDebugLog('balance_set', `calibrated=$${v.toFixed(2)}`);
                if (typeof toastr !== 'undefined') toastr.success(`已校准预付余额：$${v.toFixed(2)}，后续每楼自动精准倒扣`, '账单雷达');
            }
        });
        document.getElementById('stcr-btn-bal-clear')?.addEventListener('click', () => {
            const s = getSettings();
            s.balanceEnabled = false;
            s.balanceUsd = null;
            s.balanceInitUsd = null;
            s.balanceUpdatedAt = 0;
            const inp = document.getElementById('stcr-bal-input');
            if (inp) inp.value = '';
            saveSettings();
            updateDashboardUI();
        });
        document.getElementById('stcr-opt-hidemoney')?.addEventListener('change', (e) => {
            getSettings().hideMoneyMode = Boolean(e.target.checked);
            saveSettings();
            updateDashboardUI();
            renderAllSavedPillsInChat();
            if (typeof toastr !== 'undefined') {
                toastr.info(
                    e.target.checked
                        ? '🌿 已开启纯看缓存模式：所有金额与省钱数字已隐藏，安心看剧情～'
                        : '已恢复显示每楼账单金额与省钱统计',
                    '账单雷达',
                );
            }
        });
        document.getElementById('stcr-opt-oklock')?.addEventListener('change', (e) => {
            getSettings().autoOkLock = e.target.checked;
            saveSettings();
            updateDashboardUI();
            if (typeof toastr !== 'undefined') {
                toastr.info(
                    e.target.checked
                        ? '已开启自动「OK」思考锁（仅 Gemini 4 主对话生效，不改原预设）'
                        : '已关闭自动「OK」思考锁',
                    '账单雷达',
                );
            }
        });
        document.getElementById('stcr-opt-enabled')?.addEventListener('change', (e) => {
            getSettings().enabled = e.target.checked;
            saveSettings();
            updateFloatingChip();
            if (e.target.checked) renderAllSavedPillsInChat();
            else clearAllRenderedPills();
        });
        document.getElementById('stcr-opt-gemini-only')?.addEventListener('change', (e) => {
            getSettings().geminiOnlyMode = e.target.checked;
            saveSettings();
            updateDashboardUI();
            updateFloatingChip();
            if (typeof toastr !== 'undefined') {
                toastr.info(
                    e.target.checked
                        ? '已开启「仅对 Gemini 模型启用」：切去其他模型时雷达自动静默'
                        : '已切换为「多模型通用模式」：Gemini / Claude / OpenAI / DeepSeek 全监控',
                    '账单雷达',
                );
            }
        });
        document.getElementById('stcr-opt-pill')?.addEventListener('change', (e) => {
            getSettings().showMessagePill = e.target.checked;
            saveSettings();
            if (e.target.checked) renderAllSavedPillsInChat();
            else clearAllRenderedPills();
        });
        document.getElementById('stcr-opt-chip')?.addEventListener('change', (e) => {
            const s = getSettings();
            s.showFloatingChip = e.target.checked;
            if (e.target.checked) s.chipCollapsed = false;
            saveSettings();
            updateFloatingChip();
        });
        document.getElementById('stcr-opt-toast')?.addEventListener('change', (e) => {
            getSettings().showAlertToast = e.target.checked;
            saveSettings();
        });
        document.getElementById('stcr-opt-usd')?.addEventListener('change', (e) => {
            getSettings().showUsd = e.target.checked;
            saveSettings();
            updateDashboardUI();
            updateFloatingChip();
            renderAllSavedPillsInChat();
        });
        document.getElementById('stcr-opt-snippet')?.addEventListener('change', (e) => {
            getSettings().includeDebugSnippet = e.target.checked;
            saveSettings();
        });
        document.getElementById('stcr-opt-rate')?.addEventListener('change', (e) => {
            const v = parseFloat(e.target.value);
            if (!Number.isNaN(v) && v > 0) {
                getSettings().usdToRmb = v;
                saveSettings();
                updateDashboardUI();
                updateFloatingChip();
                renderAllSavedPillsInChat();
            }
        });
        document.getElementById('stcr-opt-mult')?.addEventListener('change', (e) => {
            const v = parseFloat(e.target.value);
            if (!Number.isNaN(v) && v > 0) {
                const s = getSettings();
                const src = getActiveSourceName();
                s.multiplierBySource = (s.multiplierBySource && typeof s.multiplierBySource === 'object') ? s.multiplierBySource : {};
                s.multiplierBySource[src] = v;
                s.priceMultiplier = v;
                saveSettings();
                updateDashboardUI();
                renderAllSavedPillsInChat();
            }
        });
        document.getElementById('stcr-btn-adv')?.addEventListener('click', () => {
            openAdvancedView();
        });
        document.getElementById('stcr-health-strip')?.addEventListener('click', () => {
            openAdvancedView();
        });
        document.getElementById('stcr-btn-audit')?.addEventListener('click', async () => {
            const box = document.getElementById('stcr-audit-box');
            if (!box) return;
            box.innerHTML = '<div style="opacity:0.75;padding:6px 2px;">🩺 正在扫描当前预设、世界书与近期请求习惯…</div>';
            box.classList.add('stcr-open');
            const res = await auditCurrentPreset();
            box.innerHTML = res.html;
            box.querySelectorAll('input[data-stcr-chk]').forEach(chk => {
                chk.addEventListener('change', (ev) => {
                    const k = ev.target.getAttribute('data-stcr-chk');
                    if (!k) return;
                    const s = getSettings();
                    s.pitfallChecklist = (s.pitfallChecklist && typeof s.pitfallChecklist === 'object') ? s.pitfallChecklist : {};
                    s.pitfallChecklist[k] = Boolean(ev.target.checked);
                    saveSettings();
                    const row = box.querySelector(`[data-stcr-chk-row="${k}"]`);
                    if (row) row.classList.toggle('stcr-chk-done', Boolean(ev.target.checked));
                    const totalChecked = box.querySelectorAll('input[data-stcr-chk]:checked').length;
                    const prog = box.querySelector('#stcr-chk-progress');
                    if (prog) prog.textContent = `${totalChecked} / 10 已达标`;
                });
            });
            box.querySelector('#stcr-btn-copy-aiprompt')?.addEventListener('click', () => {
                copyTextReliable(AI_SELF_CHECK_PROMPT, '已复制「AI 体检 + 精简前后 Diff」自检提示词！');
            });
        });
        document.getElementById('stcr-btn-copy')?.addEventListener('click', async () => {
            const s = getSettings();
            const last = getLatestMainRecord(s);
            if (s.hideMoneyMode) {
                const zenSummary = [
                    `🌿 酒馆缓存雷达 ST-CacheRadar（纯看缓存模式）`,
                    `今日有效命中：${s.stats.todayHitTurns}/${s.stats.todayTurns} 楼 ｜ 累计有效命中：${s.stats.totalHitTurns}/${s.stats.totalTurns} 楼`,
                    last ? `最近一楼：${last.model} ｜ 缓存 ${last.hitPct}% ｜ 隐藏思考 ${last.thoughtsTokens} tok${last.totalMs ? ` ｜ 首字 ${fmtSec(last.ttftMs)} / 共 ${fmtSec(last.totalMs)}` : ''}` : '',
                ].filter(Boolean).join('\n');
                copyTextReliable(zenSummary, '已复制缓存体检摘要到剪贴板！');
                return;
            }
            const matched = last ? findCompatibleSameModelBaseline(last, s) : null;
            const base = matched?.base || null;
            const opt = last && last.hitPct >= 50 ? last : null;
            const baseUsd = getTurnUsd(base, s);
            const optUsd = getTurnUsd(opt, s);
            const compareLine = (base && opt && baseUsd > optUsd + 0.008)
                ? `同模型(${matched.tierLabel})优化前后实测：${fmtRmbUsd(baseUsd, s, 2)} (思考 ${base.thoughtsTokens}) → ${fmtRmbUsd(optUsd, s, 2)} (缓存 ${opt.hitPct}% · 思考 ${opt.thoughtsTokens})，单楼直降 ${Math.round(((baseUsd - optUsd) / baseUsd) * 100)}%`
                : '';
            const summary = [
                `⚡ 酒馆账单雷达 ST-CacheRadar（Gemini 专精版）`,
                compareLine,
                `今日估算花费：${fmtRmbUsd(s.stats.todayUsd, s, 2)} ｜ 今日缓存省下：${fmtRmbUsd(s.stats.todaySavedUsd, s, 2)}`,
                `累计缓存已省：${fmtRmbUsd(s.stats.totalSavedUsd, s, 2)}（有效命中 ${s.stats.totalHitTurns}/${s.stats.totalTurns} 楼）`,
                last ? `最近一楼：${last.model} ｜ 缓存 ${last.hitPct}% (省 ${fmtRmbUsd(getTurnSavedUsd(last, s), s, 2)}) ｜ 隐藏思考 ${last.thoughtsTokens} tok${last.totalMs ? ` ｜ 首字 ${fmtSec(last.ttftMs)} / 共 ${fmtSec(last.totalMs)}` : ''} ｜ 本楼 ${fmtRmbUsd(getTurnUsd(last, s), s, 3)}` : '',
            ].filter(Boolean).join('\n');
            copyTextReliable(summary, '已复制省钱战报到剪贴板！');
        });
        document.getElementById('stcr-btn-logs')?.addEventListener('click', () => {
            const box = document.getElementById('stcr-log-box');
            if (!box) return;
            box.classList.toggle('stcr-open');
            if (box.classList.contains('stcr-open')) refreshDebugLogView();
        });
        document.getElementById('stcr-btn-refresh-logs')?.addEventListener('click', () => {
            refreshDebugLogView();
            if (typeof toastr !== 'undefined') toastr.info('已刷新排障日志', '账单雷达');
        });
        document.getElementById('stcr-btn-copy-logs')?.addEventListener('click', () => {
            const txt = buildExportableDebugLog();
            copyTextReliable(txt, '已复制脱敏排障日志！可直接发给作者或 AI 排查');
        });
        document.getElementById('stcr-btn-reset')?.addEventListener('click', () => {
            const s = getSettings();
            s.stats = JSON.parse(JSON.stringify(DEFAULT_SETTINGS.stats));
            s.stats.todayDate = getTodayStr();
            s.history = [];
            runtime.noUsageStreak = 0;
            saveSettings();
            updateDashboardUI();
            if (typeof toastr !== 'undefined') toastr.info('已清零账单雷达统计数据', '账单雷达');
        });

        updateDashboardUI();
    }

    function modelsRoughlyMatch(a, b) {
        if (!a || !b) return true;
        const x = String(a).toLowerCase();
        const y = String(b).toLowerCase();
        return x === y || x.includes(y) || y.includes(x);
    }

    function takeMatchingSnapshot(init) {
        const now = Date.now();
        // Prune stale snapshots (> 90s so cold-start EJS/WorldInfo/Prompt-Template compilation never expires prematurely)
        runtime.pendingSnapshots = runtime.pendingSnapshots.filter(s => (now - s.ts) < 90000);

        let parsedBody = null;
        if (init && typeof init.body === 'string') {
            try { parsedBody = JSON.parse(init.body); } catch {}
        }

        // If body is uncompressed JSON, match strictly first, then allow post-EJS/Prompt-Template mutation fallback
        if (parsedBody && Array.isArray(parsedBody.messages)) {
            const bModel = String(parsedBody.model || '');
            const bCount = parsedBody.messages.length;
            const bLastHash = computeLastMsgHash(parsedBody.messages);
            const hasSchema = Boolean(parsedBody.json_schema || parsedBody.response_format);

            let idx = runtime.pendingSnapshots.findIndex(s =>
                modelsRoughlyMatch(s.model, bModel) &&
                s.totalMsgCount === bCount &&
                (!bLastHash || s.lastMsgHash === bLastHash)
            );
            if (idx >= 0) {
                const matched = runtime.pendingSnapshots.splice(idx, 1)[0];
                if (matched?.isMainType) runtime.awaitingMainFetch = false;
                pushDebugLog('fetch_match', `mode=strict model=${bModel || '?'} msgs=${bCount}`);
                return matched;
            }

            // Fallback 1: another extension (e.g. ST-Prompt-Template / JS-Slash-Runner) mutated messages or took >5s on first cold turn!
            if (!hasSchema) {
                const mainCount = runtime.pendingSnapshots.filter(x => x.isMainType).length;
                const recentIdx = runtime.pendingSnapshots.findIndex(s =>
                    s.isMainType &&
                    (now - s.ts) < 60000 &&
                    (modelsRoughlyMatch(s.model, bModel) || mainCount === 1)
                );
                if (recentIdx >= 0) {
                    const baseSnap = runtime.pendingSnapshots.splice(recentIdx, 1)[0];
                    runtime.awaitingMainFetch = false;
                    pushDebugLog('fetch_match', `mode=fallback_main(post-EJS) model=${bModel || baseSnap.model} msgs=${baseSnap.totalMsgCount}->${bCount}`);
                    const finalSnap = buildRequestSnapshot({
                        ...parsedBody,
                        model: bModel || baseSnap.model,
                        chat_completion_source: parsedBody.chat_completion_source || baseSnap.source,
                        type: baseSnap.reqType || 'normal',
                    });
                    finalSnap.okLockMode = baseSnap.okLockMode || 'off';
                    finalSnap.presetName = baseSnap.presetName || finalSnap.presetName;
                    finalSnap.enabledMap = baseSnap.enabledMap || finalSnap.enabledMap;
                    finalSnap.chatLenAtStart = baseSnap.chatLenAtStart;
                    finalSnap.lastIsUserAtStart = baseSnap.lastIsUserAtStart;
                    return finalSnap;
                }

                // Fallback 2: One-shot first-entry main generation reconstruction (requires ST's char_name+user_name payload signature)
                const bodyType = String(parsedBody.type || '').toLowerCase();
                const looksLikeStMainPayload =
                    ('char_name' in parsedBody && 'user_name' in parsedBody) ||
                    ['normal', 'swipe', 'regenerate', 'continue', 'group_chat'].includes(bodyType);
                if (
                    runtime.awaitingMainFetch &&
                    looksLikeStMainPayload &&
                    bodyType !== 'quiet' &&
                    bodyType !== 'impersonate' &&
                    modelsRoughlyMatch(bModel, getActiveModelName())
                ) {
                    runtime.awaitingMainFetch = false;
                    pushDebugLog('fetch_match', `mode=reconstructed_main model=${bModel || '?'} msgs=${bCount}`);
                    return buildRequestSnapshot({
                        ...parsedBody,
                        model: bModel || getActiveModelName(),
                        type: runtime.mainGenReqType || 'normal',
                    });
                }
            }

            // No matching main snapshot -> direct side-call (e.g., LittleWhiteBox summary)!
            pushDebugLog('fetch_match', `mode=side_call model=${bModel || '?'} msgs=${bCount} schema=${hasSchema} pending=${runtime.pendingSnapshots.length}`);
            return {
                ts: now,
                chatKey: getCurrentChatKey(),
                model: bModel,
                source: String(parsedBody.chat_completion_source || ''),
                reqType: 'side_fetch',
                isMainType: false,
                presetName: '',
                enabledMap: {},
                sysText: '',
                sysLen: 0,
                sysHash: '',
                c0Hash: '',
                chatMsgs: [],
                chatMsgCount: 0,
                okLockMode: 'off',
            };
        }

        // Compressed body (Blob/Uint8Array from requestCompression): pop oldest main snapshot within 90s
        if (runtime.pendingSnapshots.length > 0) {
            const shifted = runtime.pendingSnapshots.shift();
            if (shifted?.isMainType) runtime.awaitingMainFetch = false;
            return shifted;
        }
        return null;
    }

    function installFetchInterceptor() {
        if (window.__stCacheRadarPatched) return;
        window.__stCacheRadarPatched = true;

        const origFetch = window.fetch.bind(window);
        window.fetch = async function stCacheRadarFetch(input, init) {
            const urlStr = typeof input === 'string' ? input : (input instanceof Request ? input.url : '');
            const isGenerate = urlStr.includes('/api/backends/chat-completions/generate');

            let reqSnap = null;
            if (isGenerate && getSettings().enabled) {
                reqSnap = takeMatchingSnapshot(init);
            }

            const startedAt = performance.now();
            const response = await origFetch(input, init);

            if (isGenerate && response && response.ok && getSettings().enabled) {
                try {
                    const cloned = response.clone();
                    consumeClonedResponse(cloned, reqSnap, startedAt, init?.signal);
                } catch {}
            }

            return response;
        };
    }

    function ensureMissingPillsInDom() {
        const settings = getSettings();
        if (!settings.enabled || !settings.showMessagePill) return;
        if (runtime.pendingAttachRecord) {
            tryAttachPendingRecord(null, true, false);
        }
        const chat = getCtx()?.chat;
        if (!Array.isArray(chat) || !chat.length) return;
        for (let i = Math.max(0, chat.length - 40); i < chat.length; i++) {
            const rec = chat[i]?.extra?.cacheRadar;
            if (!rec) continue;
            const mesEl = document.querySelector(`.mes[mesid="${i}"]`);
            if (mesEl && !mesEl.querySelector('.stcr-pill-wrap[data-stcr="1"]')) {
                renderPillForMessage(i, rec);
            }
        }
    }

    function ensureChatMutationObserver() {
        const chatEl = document.getElementById('chat');
        if (!chatEl || runtime.chatObserverTarget === chatEl) return;
        if (runtime.chatObserver) {
            try { runtime.chatObserver.disconnect(); } catch {}
        }
        runtime.chatObserverTarget = chatEl;
        runtime.chatObserver = new MutationObserver((mutations) => {
            // Ignore our own .stcr-pill-wrap nodes AND high-frequency token streaming inside .mes_text/.mes_reasoning
            let relevant = false;
            for (const m of mutations) {
                if (!runtime.pendingAttachRecord && m.target?.closest?.('.mes_text, .mes_reasoning, .mes_timer, .stcr-pill-wrap')) {
                    continue;
                }
                for (const n of m.addedNodes) {
                    if (n.nodeType === 1 && !n.classList?.contains('stcr-pill-wrap') && !n.closest?.('.stcr-pill-wrap')) {
                        relevant = true;
                        break;
                    }
                }
                if (relevant) break;
            }
            if (!relevant) return;
            clearTimeout(runtime.observerDebounceId);
            runtime.observerDebounceId = setTimeout(() => {
                ensureMissingPillsInDom();
            }, 180);
        });
        runtime.chatObserver.observe(chatEl, { childList: true, subtree: true });
    }

    function bindEvents() {
        const ctx = getCtx();
        if (!ctx || !ctx.eventSource || !ctx.eventTypes) return;
        const { eventSource, eventTypes } = ctx;

        if (eventTypes.GENERATION_STARTED) {
            eventSource.on(eventTypes.GENERATION_STARTED, (type, _opts, dryRun) => {
                if (dryRun) return;
                const t = String(type || 'normal').toLowerCase();
                if (t !== 'quiet' && t !== 'impersonate') {
                    runtime.awaitingMainFetch = true;
                    runtime.mainGenReqType = t;
                }
            });
        }

        if (eventTypes.CHAT_COMPLETION_SETTINGS_READY) {
            eventSource.on(eventTypes.CHAT_COMPLETION_SETTINGS_READY, (data) => {
                try {
                    const settings = getSettings();
                    if (!settings.enabled) return;
                    const snap = buildRequestSnapshot(data);
                    if (!shouldMonitorModel(snap.model, snap.source, settings)) return;
                    snap.okLockMode = injectAutoOkLock(data, settings, snap.isMainType);
                    // Refresh lastMsgHash after optional OK lock injection so fetch fingerprint matches!
                    snap.lastMsgHash = computeLastMsgHash(data?.messages);
                    runtime.pendingSnapshots.push(snap);
                    if (runtime.pendingSnapshots.length > 8) runtime.pendingSnapshots.shift();
                    pushDebugLog('settings_ready', `model=${snap.model || '?'} src=${snap.source || '?'} type=${snap.reqType} main=${snap.isMainType} msgs=${snap.totalMsgCount} sys=${snap.sysLen}c lock=${snap.okLockMode}`);
                } catch (err) {
                    pushDebugLog('settings_err', err?.message || String(err));
                }
            });
        }

        if (eventTypes.CHARACTER_MESSAGE_RENDERED) {
            eventSource.on(eventTypes.CHARACTER_MESSAGE_RENDERED, (mesId) => {
                try {
                    if (runtime.pendingAttachRecord) {
                        tryAttachPendingRecord(typeof mesId === 'number' ? mesId : null, false);
                    } else {
                        const rec = getCtx()?.chat?.[mesId]?.extra?.cacheRadar;
                        if (rec) renderPillForMessage(mesId, rec);
                    }
                } catch {}
            });
        }

        if (eventTypes.MESSAGE_SWIPED) {
            eventSource.on(eventTypes.MESSAGE_SWIPED, (mesId) => {
                try {
                    const msg = getCtx()?.chat?.[mesId];
                    const sid = msg?.swipe_id;
                    const hasSwipeSlot = Array.isArray(msg?.swipe_info) && typeof sid === 'number';
                    const swipeRec = hasSwipeSlot
                        ? (msg.swipe_info[sid]?.extra?.cacheRadar || null)
                        : (msg?.extra?.cacheRadar || null);
                    if (!swipeRec && msg?.extra?.cacheRadar) {
                        delete msg.extra.cacheRadar;
                    }
                    setTimeout(() => {
                        const curMsg = getCtx()?.chat?.[mesId];
                        const curRec = curMsg?.extra?.cacheRadar;
                        if (curRec) {
                            renderPillForMessage(mesId, curRec);
                        } else {
                            document.querySelectorAll(`.mes[mesid="${mesId}"] .stcr-pill-wrap[data-stcr="1"]`).forEach(n => n.remove());
                        }
                    }, 120);
                } catch {}
            });
        }

        if (eventTypes.GENERATION_STOPPED) {
            eventSource.on(eventTypes.GENERATION_STOPPED, () => {
                runtime.awaitingMainFetch = false;
                setTimeout(() => tryAttachPendingRecord(null, true, false), 180);
                setTimeout(() => tryAttachPendingRecord(null, true, true), 900);
                setTimeout(() => ensureMissingPillsInDom(), 1600);
            });
        }

        if (eventTypes.GENERATION_ENDED) {
            eventSource.on(eventTypes.GENERATION_ENDED, () => {
                runtime.awaitingMainFetch = false;
                setTimeout(() => tryAttachPendingRecord(null, true, false), 350);
                setTimeout(() => tryAttachPendingRecord(null, true, true), 1200);
                setTimeout(() => ensureMissingPillsInDom(), 1800);
            });
        }

        if (eventTypes.MORE_MESSAGES_LOADED) {
            eventSource.on(eventTypes.MORE_MESSAGES_LOADED, () => {
                setTimeout(() => ensureMissingPillsInDom(), 150);
            });
        }

        if (eventTypes.CHAT_CHANGED) {
            eventSource.on(eventTypes.CHAT_CHANGED, () => {
                runtime.pendingAttachRecord = null;
                runtime.awaitingMainFetch = false;
                setTimeout(() => {
                    ensureChatMutationObserver();
                    hydrateLastTurnFromHistory();
                    renderAllSavedPillsInChat();
                    updateDashboardUI();
                    updateFloatingChip();
                }, 300);
                setTimeout(() => ensureMissingPillsInDom(), 1200);
                setTimeout(() => ensureMissingPillsInDom(), 2600);
            });
        }

        // Instant model/channel switch awareness (auto standby/wake & per-channel multiplier sync)
        const onModelOrSourceChange = () => {
            setTimeout(() => {
                updateDashboardUI();
                updateFloatingChip();
            }, 80);
        };
        if (eventTypes.OAI_PRESET_CHANGED_AFTER) {
            eventSource.on(eventTypes.OAI_PRESET_CHANGED_AFTER, onModelOrSourceChange);
        }
        [
            'chat_completion_source',
            'model_google_select',
            'model_vertexai_select',
            'model_claude_select',
            'model_openai_select',
            'model_deepseek_select',
            'model_openrouter_select',
            'model_custom_select',
        ].forEach(id => {
            document.getElementById(id)?.addEventListener('change', onModelOrSourceChange);
        });
    }

    jQuery(() => {
        try {
            installFetchInterceptor();
            hydrateLastTurnFromHistory();
            mountUI();
            applyTheme(getSettings().theme || 'emerald');
            document.querySelectorAll('.stcr-theme-btn').forEach(btn => {
                btn.addEventListener('click', () => {
                    const t = btn.getAttribute('data-theme') || 'emerald';
                    getSettings().theme = t;
                    saveSettings();
                    applyTheme(t);
                });
            });
            bindEvents();
            ensureChatMutationObserver();
            updateDashboardUI();
            updateFloatingChip();
            setTimeout(() => {
                ensureChatMutationObserver();
                hydrateLastTurnFromHistory();
                renderAllSavedPillsInChat();
                updateDashboardUI();
                updateFloatingChip();
            }, 800);
            setTimeout(() => ensureMissingPillsInDom(), 2200);
            if (!runtime.timerId) {
                let tickCount = 0;
                runtime.timerId = setInterval(() => {
                    tickCount++;
                    const s = getSettings();
                    const elapsed = runtime.lastTurnFinishedAt ? (Date.now() - runtime.lastTurnFinishedAt) / 1000 : 999999;
                    if (s.enabled && (elapsed < 900 || document.getElementById('stcr-drawer')?.offsetParent)) {
                        updateFloatingChip();
                        updateWarmthBarLive(s);
                    } else if (tickCount % 15 === 0) {
                        updateFloatingChip();
                    }
                    if (tickCount % 15 === 0) {
                        updateDashboardUI();
                    }
                }, 1000);
            }
            pushDebugLog('init', `v${VERSION} ready | src=${getActiveSourceName()} model=${getActiveModelName() || '?'}`);
            console.info(`[ST-CacheRadar] v${VERSION} loaded (by ${AUTHOR})`);
        } catch (err) {
            console.error('[ST-CacheRadar] init error:', err);
        }
    });
})();
