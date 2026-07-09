/**
 * CM Structure Dashboard — 前端逻辑 (V2.0 - Marker Priority Engine)
 *
 * Display Modes:
 *   Trading  — 每根 bar 最多 1 个 marker，按优先级: BOS > CHoCH > Swing > Gap
 *              隐藏的标记汇总显示在 tooltip 中
 *   Structure — 每根 bar 最多 2 个 marker，其余聚合到 tooltip
 *   Replay   — 全部显示, reference swing 高亮, break level line
 *
 * Marker Priority (lower = higher):
 *   0: BOS
 *   1: CHoCH / CHoCH_CONFIRM
 *   2: Swing (strength >= 2)
 *   3: Gap
 *   4: Swing (strength < 2)
 */

// ══════════════════════════════════════════════════════════════════
// 全局状态
// ══════════════════════════════════════════════════════════════════

let chart = null;
let candleSeries = null;
let volumeSeries = null;
let currentSymbol = '';
let currentTimeframe = '1m';
let lastOverlays = null;
let lastBars = null;
let replayPriceLines = [];
let markerEventMap = new Map(); // time -> event_id (for click-to-replay)
let isReplayMode = false;

const API_BASE = '';

// ══════════════════════════════════════════════════════════════════
// 工具函数
// ══════════════════════════════════════════════════════════════════

function setStatus(msg) {
    document.getElementById('status-text').textContent = msg;
}

function parseTime(isoStr) {
    if (!isoStr) return 0;
    // 强制按 UTC 解析，保持真实时间轴（含间隙）
    let s = isoStr;
    if (!s.endsWith('Z') && !s.includes('+') && !s.includes('-', 10)) {
        s += 'Z';
    }
    return Math.floor(new Date(s).getTime() / 1000);
}

function formatTime(isoStr) {
    if (!isoStr) return '-';
    let s = isoStr;
    if (!s.endsWith('Z') && !s.includes('+') && !s.includes('-', 10)) {
        s += 'Z';
    }
    // 以 UTC 时间展示，与 API bar_time 保持一致
    return new Date(s).toISOString().replace('T', ' ').slice(0, 19);
}

function formatPrice(p) {
    if (p == null) return '-';
    return Number(p).toFixed(2);
}

async function fetchJSON(url) {
    const resp = await fetch(url);
    if (!resp.ok) throw new Error(`HTTP ${resp.status}`);
    return resp.json();
}

function getDisplayMode() {
    return document.getElementById('sel-display-mode').value;
}

function getToggles() {
    return {
        swing: document.getElementById('chk-swing').checked,
        events: document.getElementById('chk-events').checked,
        gap: document.getElementById('chk-gap').checked,
        labels: document.getElementById('chk-labels').checked,
        volume: document.getElementById('chk-volume').checked,
    };
}

// ══════════════════════════════════════════════════════════════════
// 初始化
// ══════════════════════════════════════════════════════════════════

document.addEventListener('DOMContentLoaded', init);

async function init() {
    createChart();

    document.getElementById('btn-load').addEventListener('click', loadData);
    document.getElementById('sel-symbol').addEventListener('change', loadData);
    document.getElementById('sel-timeframe').addEventListener('change', loadData);
    document.getElementById('sel-display-mode').addEventListener('change', applyOverlayFilters);
    document.getElementById('chk-swing').addEventListener('change', applyOverlayFilters);
    document.getElementById('chk-events').addEventListener('change', applyOverlayFilters);
    document.getElementById('chk-gap').addEventListener('change', applyOverlayFilters);
    document.getElementById('chk-labels').addEventListener('change', applyOverlayFilters);
    document.getElementById('chk-volume').addEventListener('change', toggleVolume);

    await loadSymbols();
}

function createChart() {
    const container = document.getElementById('chart-container');
    chart = LightweightCharts.createChart(container, {
        width: container.clientWidth,
        height: container.clientHeight,
        layout: {
            background: { type: 'solid', color: '#1a1a2e' },
            textColor: '#888',
        },
        grid: {
            vertLines: { color: '#0f346033' },
            horzLines: { color: '#0f346033' },
        },
        crosshair: { mode: LightweightCharts.CrosshairMode.Normal },
        timeScale: {
            timeVisible: true,
            secondsVisible: false,
            borderColor: '#0f3460',
        },
        rightPriceScale: { borderColor: '#0f3460' },
    });

    candleSeries = chart.addCandlestickSeries({
        upColor: '#34d399', downColor: '#fb7185',
        borderUpColor: '#34d399', borderDownColor: '#fb7185',
        wickUpColor: '#34d399', wickDownColor: '#fb7185',
    });

    volumeSeries = chart.addHistogramSeries({
        priceFormat: { type: 'volume' },
        priceScaleId: '',
        scaleMargins: { top: 0.9, bottom: 0 },
    });

    const ro = new ResizeObserver(() => {
        chart.applyOptions({ width: container.clientWidth, height: container.clientHeight });
    });
    ro.observe(container);

    // ── Click handler: detect clicks on event markers for replay ──
    chart.subscribeClick((param) => {
        if (!param.time || isReplayMode) return;
        const eventId = markerEventMap.get(param.time);
        if (eventId) {
            console.log(`[Replay] Marker clicked, event_id=${eventId}`);
            loadReplay(eventId);
        }
    });
}

function toggleVolume() {
    const show = document.getElementById('chk-volume').checked;
    volumeSeries.applyOptions({ visible: show });
}

// ══════════════════════════════════════════════════════════════════
// 加载合约列表
// ══════════════════════════════════════════════════════════════════

async function loadSymbols() {
    try {
        setStatus('Loading symbols...');
        const data = await fetchJSON(`${API_BASE}/api/matrix`);
        const sel = document.getElementById('sel-symbol');
        sel.innerHTML = '';
        data.forEach(item => {
            const opt = document.createElement('option');
            opt.value = item.symbol;
            opt.textContent = item.symbol;
            sel.appendChild(opt);
        });
        if (data.length > 0) {
            currentSymbol = data[0].symbol;
            await loadData();
        }
        setStatus('Ready');
    } catch (e) {
        setStatus('Error: ' + e.message);
    }
}

// ══════════════════════════════════════════════════════════════════
// 加载数据
// ══════════════════════════════════════════════════════════════════

async function loadData() {
    currentSymbol = document.getElementById('sel-symbol').value;
    currentTimeframe = document.getElementById('sel-timeframe').value;
    const limit = document.getElementById('inp-limit').value || 300;

    if (!currentSymbol) return;
    setStatus('Loading...');
    clearPriceLines();

    try {
        const [bars, overlays, matrix, stats, chartData] = await Promise.all([
            fetchJSON(`${API_BASE}/api/bars?symbol=${encodeURIComponent(currentSymbol)}&timeframe=${currentTimeframe}&limit=${limit}`),
            fetchJSON(`${API_BASE}/api/overlays?symbol=${encodeURIComponent(currentSymbol)}&timeframe=${currentTimeframe}&limit=${limit}`),
            fetchJSON(`${API_BASE}/api/matrix/${encodeURIComponent(currentSymbol)}`),
            fetchJSON(`${API_BASE}/api/stats/events?symbol=${encodeURIComponent(currentSymbol)}&days=1`),
            fetchJSON(`${API_BASE}/api/cm/chart?symbol=${encodeURIComponent(currentSymbol)}&timeframe=${currentTimeframe}&limit=${limit}`),
        ]);

        // V1.4.2 架构守卫: bars 和 overlays 必须是同一 timeframe
        // 前端标记 timeframe 用于后续验证
        overlays._timeframe = currentTimeframe;
        overlays._symbol = currentSymbol;

        lastBars = bars;
        lastOverlays = overlays;

        renderChart(bars);
        applyOverlayFilters();
        renderStructurePanel(chartData, matrix);
        renderStructureHeader(matrix);
        renderEvents(matrix.recent_events || []);
        renderStats(stats);

        setStatus(`${currentSymbol} / ${currentTimeframe} | ${bars.length} bars`);
    } catch (e) {
        setStatus('Error: ' + e.message);
        console.error(e);
    }
}

// ══════════════════════════════════════════════════════════════════
// 渲染 K线
// ══════════════════════════════════════════════════════════════════

function renderChart(bars) {
    if (!bars || bars.length === 0) {
        candleSeries.setData([]);
        volumeSeries.setData([]);
        return;
    }

    candleSeries.setData(bars.map(b => ({
        time: parseTime(b.bar_time),
        open: b.open, high: b.high, low: b.low, close: b.close,
    })));

    volumeSeries.setData(bars.map(b => ({
        time: parseTime(b.bar_time),
        value: b.volume || 0,
        color: b.close >= b.open ? '#34d39944' : '#fb718544',
    })));

    chart.timeScale().fitContent();
}

// ══════════════════════════════════════════════════════════════════
// Swing 过滤 & 压缩
// ══════════════════════════════════════════════════════════════════

function filterSwings(swings, mode) {
    /**
     * Trading: strength >= 2 only
     * Structure: strength >= 2
     * Replay: all
     */
    if (mode === 'replay') return swings;
    return swings.filter(s => (s.strength || 1) >= 2);
}

function compressSwings(swings, mode) {
    /**
     * 相邻同类型、价格接近的 swing 只保留 strength 最大的。
     * 用于 Trading 模式减少噪音。
     * Structure/Replay 不压缩。
     */
    if (mode !== 'trading' || swings.length <= 1) return swings;

    const result = [];
    let i = 0;

    while (i < swings.length) {
        let best = swings[i];
        let j = i + 1;

        // 向前看同类型、间距 <= 5 bars (通过时间判断: 5分钟内 for 1m)
        while (j < swings.length && swings[j].type === best.type) {
            const timeDiff = Math.abs(parseTime(swings[j].bar_time) - parseTime(best.bar_time));
            // 5 bars ~ 300 秒 (1m), 放宽到 600s 覆盖多周期
            if (timeDiff > 600) break;

            // 保留 strength 最大
            if ((swings[j].strength || 1) > (best.strength || 1)) {
                best = swings[j];
            }
            j++;
        }

        result.push(best);
        i = j;
    }

    return result;
}

// ══════════════════════════════════════════════════════════════════
// 叠加标记渲染 (mode-aware)
// ══════════════════════════════════════════════════════════════════

function applyOverlayFilters() {
    if (!lastOverlays) return;

    // V1.4.2 架构守卫: 如果 overlay timeframe 与当前选择不一致，警告并跳过
    if (lastOverlays._timeframe && lastOverlays._timeframe !== currentTimeframe) {
        console.warn(`[Architecture Guard] Overlay tf=${lastOverlays._timeframe} != chart tf=${currentTimeframe}. Skipping overlay render.`);
        candleSeries.setMarkers([]);
        return;
    }

    clearPriceLines();
    renderOverlays(lastOverlays);
}

function renderOverlays(overlays) {
    const mode = getDisplayMode();
    const toggles = getToggles();

    // ══════════════════════════════════════════════════════════════
    // Marker Priority Engine (V2)
    //
    // Priority (lower number = higher priority):
    //   0 = BOS
    //   1 = CHoCH / CHoCH_CONFIRM
    //   2 = Swing (strength >= 2)
    //   3 = Gap
    //   4 = Swing (strength < 2)
    //
    // In Trading mode: same bar → only show the highest-priority
    // marker. Hidden items are listed in the tooltip text.
    //
    // In Structure/Replay mode: show up to 2 markers per bar,
    // aggregate the rest into tooltip.
    // ══════════════════════════════════════════════════════════════

    // Collect all candidate markers into a per-bar bucket
    // Key = unix timestamp
    const barBuckets = new Map();

    function addToBucket(time, item) {
        if (!barBuckets.has(time)) barBuckets.set(time, []);
        barBuckets.get(time).push(item);
    }

    // ─── Swing candidates ───
    if (toggles.swing && overlays.swings) {
        let swings = filterSwings(overlays.swings, mode);
        swings = compressSwings(swings, mode);

        const seen = new Set();
        swings.forEach(s => {
            const dedupKey = `SW|${s.bar_time}|${s.type}`;
            if (seen.has(dedupKey)) return;
            seen.add(dedupKey);

            const isHigh = s.type === 'HIGH';
            const strength = s.strength || 1;
            const label = s.structure_label || (isHigh ? 'H' : 'L');
            const priority = strength >= 2 ? 2 : 4;

            let text;
            if (mode === 'trading') {
                text = strength >= 3 ? `${label}-${strength}` : (toggles.labels ? label : '\u2022');
            } else {
                text = strength > 1 ? `${label}-${strength}` : label;
            }

            addToBucket(parseTime(s.bar_time), {
                priority,
                category: 'swing',
                summary: `Swing ${s.type} ${formatPrice(s.price)}`,
                marker: {
                    position: isHigh ? 'aboveBar' : 'belowBar',
                    color: isHigh ? '#fbbf24' : '#818cf8',
                    shape: isHigh ? 'arrowDown' : 'arrowUp',
                    text,
                    size: strength >= 3 ? 2 : (strength >= 2 ? 1 : 0),
                },
            });
        });
    }

    // ─── Event candidates ───
    if (toggles.events && overlays.events) {
        const seen = new Set();
        overlays.events.forEach(ev => {
            const dedupKey = `EV|${ev.event_time}|${ev.event_type}|${ev.direction}`;
            if (seen.has(dedupKey)) return;
            seen.add(dedupKey);

            const isUp = ev.direction === 'UP';
            let priority, color, text;

            if (ev.event_type === 'BOS') {
                priority = 0;
                color = isUp ? '#60a5fa' : '#f97316';
                text = '\u25C6 BOS';
            } else if (ev.event_type === 'CHoCH') {
                priority = 1;
                color = isUp ? '#34d399' : '#fb7185';
                text = isUp ? '\u2B06 CHoCH' : '\u2B07 CHoCH';
            } else if (ev.event_type === 'CHoCH_CONFIRM') {
                priority = 1;
                color = isUp ? '#86efac' : '#fca5a5';
                text = '\u2713 CONFIRM';
            } else {
                priority = 3; // Unknown event treated as low priority
                color = '#888';
                text = ev.event_type;
            }

            if (!toggles.labels) text = shortType(ev.event_type);

            addToBucket(parseTime(ev.event_time), {
                priority,
                category: 'event',
                event_id: ev.id || null,
                summary: `${ev.event_type} ${ev.direction} @${formatPrice(ev.price)}`,
                marker: {
                    position: isUp ? 'belowBar' : 'aboveBar',
                    color,
                    shape: isUp ? 'arrowUp' : 'arrowDown',
                    text,
                    size: 2,
                },
            });
        });
    }

    // ─── Gap candidates (placeholder for future gap data) ───
    // Gap markers would be added here when gap data is available.
    // Toggle already wired via toggles.gap for forward-compatibility.

    // ══════════════════════════════════════════════════════════════
    // Priority Resolution: pick winner(s) per bar
    // ══════════════════════════════════════════════════════════════

    const finalMarkers = [];
    const maxPerBar = mode === 'trading' ? 1 : 2;
    markerEventMap = new Map(); // Reset on each render

    for (const [time, items] of barBuckets.entries()) {
        // Sort by priority (ascending = higher priority first)
        items.sort((a, b) => a.priority - b.priority);

        // Winners
        const winners = items.slice(0, maxPerBar);
        const hidden = items.slice(maxPerBar);

        // Track event_id for the highest-priority event on this bar
        const primaryEventId = winners.find(w => w.event_id)?.event_id
            || hidden.find(h => h.event_id)?.event_id
            || null;
        if (primaryEventId) {
            markerEventMap.set(time, primaryEventId);
        }

        winners.forEach((item, idx) => {
            let text = item.marker.text;

            // Append hidden count as tooltip hint on the primary marker
            if (idx === 0 && hidden.length > 0) {
                const hiddenSummary = hidden.map(h => h.summary).join(' | ');
                // Lightweight Charts marker text supports simple display
                // Show count indicator + hidden details
                text = `${text} [+${hidden.length}]`;
                // Store full detail in a title-style suffix for readability
                // (lightweight-charts shows marker text on hover)
                text = `${text}\n${hiddenSummary}`;
            }

            finalMarkers.push({
                time,
                position: item.marker.position,
                color: item.marker.color,
                shape: item.marker.shape,
                text,
                size: item.marker.size,
            });
        });
    }

    finalMarkers.sort((a, b) => a.time - b.time);
    candleSeries.setMarkers(finalMarkers);
}

function makeEventMarker(ev, time, showLabel) {
    const isUp = ev.direction === 'UP';
    let text;

    if (ev.event_type === 'CHoCH') {
        text = isUp ? '\u2B06 CHoCH' : '\u2B07 CHoCH';
    } else if (ev.event_type === 'CHoCH_CONFIRM') {
        text = '\u2713 CONFIRM';
    } else {
        text = '\u25C6 BOS';
    }

    if (!showLabel) {
        text = shortType(ev.event_type);
    }

    return {
        time,
        position: isUp ? 'belowBar' : 'aboveBar',
        color: getEventColor(ev),
        shape: isUp ? 'arrowUp' : 'arrowDown',
        text,
        size: 2,
    };
}

function getEventColor(ev) {
    const isUp = ev.direction === 'UP';
    if (ev.event_type === 'CHoCH') return isUp ? '#34d399' : '#fb7185';
    if (ev.event_type === 'CHoCH_CONFIRM') return isUp ? '#86efac' : '#fca5a5';
    return isUp ? '#60a5fa' : '#f97316';  // BOS
}

function shortType(t) {
    if (t === 'CHoCH') return 'CHoCH';
    if (t === 'CHoCH_CONFIRM') return 'CONF';
    return 'BOS';
}

// ══════════════════════════════════════════════════════════════════
// Price Lines (for Replay break level)
// ══════════════════════════════════════════════════════════════════

function clearPriceLines() {
    replayPriceLines.forEach(line => {
        try { candleSeries.removePriceLine(line); } catch (e) {}
    });
    replayPriceLines = [];
}

function addBreakLevelLine(price, label, color) {
    if (!price) return;
    const line = candleSeries.createPriceLine({
        price: Number(price),
        color: color,
        lineWidth: 1,
        lineStyle: LightweightCharts.LineStyle.Dashed,
        axisLabelVisible: true,
        title: label,
    });
    replayPriceLines.push(line);
}

// ══════════════════════════════════════════════════════════════════
// 顶部结构状态
// ══════════════════════════════════════════════════════════════════

function renderStructureHeader(matrix) {
    const el = document.getElementById('structure-header');
    if (!matrix || !matrix.timeframes) { el.textContent = ''; return; }

    const tfOrder = ['1h', '15m', '5m', '1m'];
    const parts = [];
    tfOrder.forEach(tf => {
        const info = matrix.timeframes[tf];
        if (!info) return;
        const c = info.trend === 'UP' ? '#34d399' : info.trend === 'DOWN' ? '#fb7185' : '#fbbf24';
        parts.push(`<span style="color:${c};font-weight:700">${tf} ${info.trend}</span>`);
    });
    el.innerHTML = parts.join(' &nbsp; ');
}

// ══════════════════════════════════════════════════════════════════
// 右侧 Structure Panel
// ══════════════════════════════════════════════════════════════════

function renderStructurePanel(chartData, matrix) {
    const container = document.getElementById('structure-panel-content');
    if (!chartData) {
        container.innerHTML = '<div style="color:#555;font-size:12px;">No data</div>';
        return;
    }

    const state = chartData.state || {};
    const latestEvent = chartData.latest_event || null;
    const trend = state.trend || 'UNKNOWN';

    let html = '';

    // ── Symbol & Timeframe ──
    html += `<div class="sp-section">
        <div class="sp-label">Symbol</div>
        <div class="sp-value">${chartData.symbol || '-'}</div>
        <div class="sp-label" style="margin-top:6px">Timeframe</div>
        <div class="sp-value">${chartData.timeframe || '-'}</div>
    </div>`;

    // ── Current Trend ──
    html += `<div class="sp-section">
        <div class="sp-label">Current Trend</div>
        <div class="sp-value sp-trend-${trend}">${trend}</div>
        ${state.previous_trend ? `<div style="font-size:10px;color:#666;margin-top:2px">prev: ${state.previous_trend}</div>` : ''}
        ${state.confidence != null ? `<div style="font-size:10px;color:#666">conf: ${Math.round(state.confidence)}</div>` : ''}
    </div>`;

    // ── Structure Levels (HH/HL/LH/LL) ──
    html += `<div class="sp-section">
        <div class="sp-label">Structure Levels</div>
        <div class="sp-levels">
            <div class="sp-level-item"><span class="lbl">HH</span> <span class="val up">${formatPrice(state.last_hh)}</span></div>
            <div class="sp-level-item"><span class="lbl">HL</span> <span class="val up">${formatPrice(state.last_hl)}</span></div>
            <div class="sp-level-item"><span class="lbl">LH</span> <span class="val down">${formatPrice(state.last_lh)}</span></div>
            <div class="sp-level-item"><span class="lbl">LL</span> <span class="val down">${formatPrice(state.last_ll)}</span></div>
        </div>
    </div>`;

    // ── Sequence ──
    if (state.structure_sequence) {
        const seq = state.structure_sequence;
        const seqDisplay = Array.isArray(seq) ? seq.join(' → ') : String(seq);
        html += `<div class="sp-section">
            <div class="sp-label">Sequence</div>
            <div class="sp-sequence">${seqDisplay}</div>
        </div>`;
    }

    // ── Latest Event ──
    html += `<div class="sp-section">
        <div class="sp-label">Last Event</div>`;

    if (latestEvent) {
        const evColor = latestEvent.direction === 'UP' ? '#34d399' : '#fb7185';
        const evTypeColor = latestEvent.event_type === 'BOS' ? '#60a5fa'
            : latestEvent.event_type === 'CHoCH' ? '#f472b6' : '#a78bfa';
        const evTime = latestEvent.bar_time
            ? new Date(latestEvent.bar_time.endsWith('Z') ? latestEvent.bar_time : latestEvent.bar_time + 'Z')
                .toISOString().replace('T', ' ').slice(11, 19)
            : '-';

        html += `<div class="sp-event-card" onclick="scrollToEventTime('${latestEvent.bar_time}')">
            <div class="sp-event-type" style="color:${evTypeColor}">${latestEvent.event_type}
                <span style="color:${evColor}; margin-left:4px">${latestEvent.direction}</span>
            </div>
            <div class="sp-event-detail">
                Price: <strong>${formatPrice(latestEvent.price)}</strong>
            </div>
            <div class="sp-event-detail">
                Time: ${evTime}
            </div>
            ${latestEvent.confidence != null ? `<div class="sp-event-detail">Conf: ${Math.round(latestEvent.confidence)}</div>` : ''}
        </div>`;
    } else {
        html += `<div style="color:#555;font-size:11px;">No events</div>`;
    }
    html += `</div>`;

    // ── Multi-TF mini matrix ──
    if (matrix && matrix.timeframes) {
        html += `<div class="sp-section">
            <div class="sp-label">Multi-TF Overview</div>`;
        const tfOrder = ['1h', '15m', '5m', '1m'];
        tfOrder.forEach(tf => {
            const info = matrix.timeframes[tf];
            if (!info) return;
            html += `<div class="sp-tf-row">
                <span class="tf">${tf}</span>
                <span class="trend-badge trend-${info.trend}">${info.trend}</span>
            </div>`;
        });
        html += `</div>`;
    }

    container.innerHTML = html;
}

/**
 * 点击事件卡片时，滚动 K 线图到对应时间
 */
function scrollToEventTime(barTimeStr) {
    if (!barTimeStr || !lastBars || lastBars.length === 0) return;
    const targetTime = parseTime(barTimeStr);
    // Find the closest bar index
    const barIndex = lastBars.findIndex(b => parseTime(b.bar_time) >= targetTime);
    if (barIndex >= 0) {
        // Scroll so the event is roughly centered
        const offset = -(lastBars.length - barIndex - Math.min(20, Math.floor(lastBars.length / 4)));
        chart.timeScale().scrollToPosition(offset, false);
    }
}

// Expose for onclick
window.scrollToEventTime = scrollToEventTime;

// ══════════════════════════════════════════════════════════════════
// 底部事件列表
// ══════════════════════════════════════════════════════════════════

function renderEvents(events) {
    const tbody = document.getElementById('events-tbody');
    if (!events || events.length === 0) {
        tbody.innerHTML = '<tr><td colspan="11" style="color:#555">No events</td></tr>';
        return;
    }
    let html = '';
    events.forEach(ev => {
        const refSwing = ev.reference_swing_id ? `#${ev.reference_swing_id}` : '-';
        html += `<tr>
            <td>${formatTime(ev.event_time)}</td>
            <td>${ev.timeframe || '-'}</td>
            <td class="ev-${ev.event_type}">${ev.event_type}</td>
            <td class="ev-${ev.direction}">${ev.direction}</td>
            <td>${formatPrice(ev.price)}</td>
            <td>${formatPrice(ev.reference_price)}</td>
            <td>${formatPrice(ev.break_size)}</td>
            <td>${ev.break_percent != null ? ev.break_percent.toFixed(4) + '%' : '-'}</td>
            <td>${ev.confidence != null ? Math.round(ev.confidence) : '-'}</td>
            <td>${refSwing}</td>
            <td>${ev.id ? `<span class="clickable" onclick="replayEvent(${ev.id})">Replay</span>` : '-'}</td>
        </tr>`;
    });
    tbody.innerHTML = html;
}

// ══════════════════════════════════════════════════════════════════
// 统计
// ══════════════════════════════════════════════════════════════════

function renderStats(stats) {
    const bar = document.getElementById('stats-bar');
    if (!stats || !stats.breakdown) { bar.innerHTML = ''; return; }

    let html = `<span class="stat-item">24h: <span>${stats.total_events}</span></span>`;
    Object.entries(stats.breakdown).forEach(([key, val]) => {
        const cls = key.endsWith('_UP') ? 'ev-UP' : 'ev-DOWN';
        html += `<span class="stat-item"><span class="${cls}">${key}</span>:<span>${val.count}</span></span>`;
    });
    bar.innerHTML = html;
}

// ══════════════════════════════════════════════════════════════════
// 复盘 (CM Replay — click-to-replay via /api/cm/replay)
// ══════════════════════════════════════════════════════════════════

async function loadReplay(eventId) {
    if (!eventId) return;
    setStatus(`Replay #${eventId}...`);
    isReplayMode = true;

    try {
        const data = await fetchJSON(`${API_BASE}/api/cm/replay?event_id=${eventId}`);
        const ev = data.event;

        // ── 合并 before + after 为一条 K 线序列 ──
        const allBars = [...(data.before || []), ...(data.after || [])];

        if (allBars.length === 0) {
            setStatus('Replay: no bars');
            isReplayMode = false;
            return;
        }

        // ── 渲染 K 线 (使用 time 字段) ──
        candleSeries.setData(allBars.map(b => ({
            time: parseTime(b.time),
            open: b.open, high: b.high, low: b.low, close: b.close,
        })));

        volumeSeries.setData(allBars.map(b => ({
            time: parseTime(b.time),
            value: b.volume || 0,
            color: b.close >= b.open ? '#34d39944' : '#fb718544',
        })));

        // ── 在事件时间放置高亮 marker ──
        const evTime = parseTime(ev.time);
        const isUp = ev.direction === 'UP';
        const evColor = ev.event_type === 'BOS' ? '#60a5fa'
            : ev.event_type === 'CHoCH' ? '#f472b6' : '#a78bfa';

        candleSeries.setMarkers([{
            time: evTime,
            position: isUp ? 'belowBar' : 'aboveBar',
            color: '#fff',
            shape: isUp ? 'arrowUp' : 'arrowDown',
            text: `▶ ${ev.event_type} ${ev.direction}`,
            size: 3,
        }]);

        // ── Break level 水平线 ──
        clearPriceLines();
        if (ev.reference_price) {
            addBreakLevelLine(ev.reference_price, `Ref: ${formatPrice(ev.reference_price)}`, '#fbbf24');
        }
        if (ev.price) {
            addBreakLevelLine(ev.price, `Break: ${formatPrice(ev.price)}`, isUp ? '#34d399' : '#fb7185');
        }

        // ── 定位到事件附近 ──
        const barIndex = allBars.findIndex(b => parseTime(b.time) >= evTime);
        if (barIndex >= 0) {
            chart.timeScale().scrollToPosition(-(allBars.length - barIndex - 15), false);
        } else {
            chart.timeScale().fitContent();
        }

        // ── 更新 Structure Panel 为 Replay 信息 ──
        renderReplayPanel(ev, data.before.length, data.after.length);

        setStatus(`Replay: #${eventId} ${ev.event_type} ${ev.direction} @${formatPrice(ev.price)}`);
    } catch (e) {
        setStatus('Replay error: ' + e.message);
        console.error(e);
        isReplayMode = false;
    }
}

/**
 * 退出 Replay 模式，恢复正常视图
 */
function exitReplay() {
    isReplayMode = false;
    loadData(); // 重新加载正常数据
}

/**
 * Replay 模式下的右侧面板
 */
function renderReplayPanel(ev, beforeCount, afterCount) {
    const container = document.getElementById('structure-panel-content');
    const evColor = ev.direction === 'UP' ? '#34d399' : '#fb7185';
    const evTypeColor = ev.event_type === 'BOS' ? '#60a5fa'
        : ev.event_type === 'CHoCH' ? '#f472b6' : '#a78bfa';
    const evTime = ev.time
        ? formatTime(ev.time)
        : '-';

    let html = `
        <div class="sp-section">
            <div class="sp-label">Replay Mode</div>
            <div class="sp-value" style="color:#4cc9f0;font-size:12px;">Event #${ev.id}</div>
        </div>
        <div class="sp-section">
            <div class="sp-label">Event</div>
            <div class="sp-event-card" style="cursor:default;">
                <div class="sp-event-type" style="color:${evTypeColor}">${ev.event_type}
                    <span style="color:${evColor}; margin-left:4px">${ev.direction}</span>
                </div>
                <div class="sp-event-detail">Price: <strong>${formatPrice(ev.price)}</strong></div>
                <div class="sp-event-detail">Ref: ${formatPrice(ev.reference_price)}</div>
                <div class="sp-event-detail">Time: ${evTime}</div>
                ${ev.break_size != null ? `<div class="sp-event-detail">Break: ${formatPrice(ev.break_size)} (${ev.break_percent != null ? ev.break_percent.toFixed(4) + '%' : '-'})</div>` : ''}
                ${ev.confidence != null ? `<div class="sp-event-detail">Conf: ${Math.round(ev.confidence)}</div>` : ''}
            </div>
        </div>
        <div class="sp-section">
            <div class="sp-label">Chart Range</div>
            <div style="font-size:12px;color:#aaa;">
                Before: <strong style="color:#e0e0e0;">${beforeCount}</strong> bars<br>
                After: <strong style="color:#e0e0e0;">${afterCount}</strong> bars
            </div>
        </div>
        <div class="sp-section" style="border-bottom:none;">
            <button onclick="exitReplay()" style="
                background:#4cc9f0; color:#1a1a2e; border:none;
                padding:6px 14px; border-radius:4px; font-size:12px;
                font-weight:600; cursor:pointer; width:100%;
            ">← Exit Replay</button>
        </div>
    `;

    container.innerHTML = html;
}

// Expose for onclick
window.loadReplay = loadReplay;
window.exitReplay = exitReplay;


// ══════════════════════════════════════════════════════════════════
// 复盘 (Legacy Replay — via /api/replay, used by bottom event list)
// ══════════════════════════════════════════════════════════════════

async function replayEvent(eventId) {
    if (!eventId) return;
    setStatus(`Replay #${eventId}...`);

    // 自动切到 Replay 模式
    document.getElementById('sel-display-mode').value = 'replay';

    try {
        const data = await fetchJSON(`${API_BASE}/api/replay?event_id=${eventId}`);

        if (data.bars && data.bars.length > 0) {
            lastBars = data.bars;
            renderChart(data.bars);
        }

        // 构建 overlays with reference swing highlight
        const overlays = { swings: data.swings || [], events: data.events || [] };

        if (data.event && data.event.reference_swing_id) {
            overlays.swings = overlays.swings.map(s => {
                if (s.id === data.event.reference_swing_id) {
                    return { ...s, _highlight: true };
                }
                return s;
            });
        }

        lastOverlays = overlays;
        renderOverlaysReplay(overlays, data.event);

        // Break level line
        clearPriceLines();
        if (data.event) {
            if (data.event.reference_price) {
                addBreakLevelLine(
                    data.event.reference_price,
                    `Ref: ${formatPrice(data.event.reference_price)}`,
                    '#ff0'
                );
            }
            if (data.event.price) {
                addBreakLevelLine(
                    data.event.price,
                    `Break: ${formatPrice(data.event.price)}`,
                    data.event.direction === 'UP' ? '#34d399' : '#fb7185'
                );
            }
        }

        // 定位到事件时间
        if (data.event && data.event.event_time && data.bars && data.bars.length > 0) {
            const evTime = parseTime(data.event.event_time);
            const barIndex = data.bars.findIndex(b => parseTime(b.bar_time) >= evTime);
            if (barIndex >= 0) {
                chart.timeScale().scrollToPosition(-(data.bars.length - barIndex - 10), false);
            }
        }

        setStatus(`Replay: #${eventId} ${data.event.event_type}_${data.event.direction}`);
    } catch (e) {
        setStatus('Replay error: ' + e.message);
        console.error(e);
    }
}

function renderOverlaysReplay(overlays, targetEvent) {
    const markers = [];
    const seenKeys = new Set();

    // All swings (no filter in replay)
    if (overlays.swings) {
        overlays.swings.forEach(s => {
            const dedupKey = `SW|${s.bar_time}|${s.type}`;
            if (seenKeys.has(dedupKey)) return;
            seenKeys.add(dedupKey);

            const isHigh = s.type === 'HIGH';
            const strength = s.strength || 1;
            const label = s.structure_label || (isHigh ? 'H' : 'L');
            const isRef = s._highlight;

            const color = isRef ? '#ff0' : (isHigh ? '#fbbf24' : '#818cf8');
            const text = isRef ? `\u2605 ${label}` : (strength > 1 ? `${label}-${strength}` : label);

            markers.push({
                time: parseTime(s.bar_time),
                position: isHigh ? 'aboveBar' : 'belowBar',
                color,
                shape: isHigh ? 'arrowDown' : 'arrowUp',
                text,
                size: isRef ? 3 : (strength >= 3 ? 2 : (strength >= 2 ? 1 : 0)),
            });
        });
    }

    // All events
    if (overlays.events) {
        overlays.events.forEach(ev => {
            const dedupKey = `EV|${ev.event_time}|${ev.event_type}|${ev.direction}`;
            if (seenKeys.has(dedupKey)) return;
            seenKeys.add(dedupKey);

            const isUp = ev.direction === 'UP';
            const isTarget = targetEvent && ev.id === targetEvent.id;
            let color, text;

            if (ev.event_type === 'CHoCH') {
                color = isUp ? '#34d399' : '#fb7185';
                text = isUp ? '\u2B06 CHoCH' : '\u2B07 CHoCH';
            } else if (ev.event_type === 'CHoCH_CONFIRM') {
                color = isUp ? '#86efac' : '#fca5a5';
                text = '\u2713 CONFIRM';
            } else {
                color = isUp ? '#60a5fa' : '#f97316';
                text = '\u25C6 BOS';
            }

            if (isTarget) {
                text = '\u25B6 ' + text;
                color = '#fff';
            }

            markers.push({
                time: parseTime(ev.event_time),
                position: isUp ? 'belowBar' : 'aboveBar',
                color,
                shape: isUp ? 'arrowUp' : 'arrowDown',
                text,
                size: isTarget ? 3 : 2,
            });
        });
    }

    markers.sort((a, b) => a.time - b.time);
    candleSeries.setMarkers(markers);
}

// 暴露给 HTML onclick
window.replayEvent = replayEvent;
