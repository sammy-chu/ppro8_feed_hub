/**
 * CM K-Line + Swing Overlay MVP
 *
 * K线: /api/cm/bars → candlestick + volume
 * Swing: /api/cm/swings → SH/SL markers (toggleable)
 * Gap: 检测并标记数据空档
 * Info Bar: crosshair 移动更新 OHLCV + swing 信息
 */

let chart = null;
let candleSeries = null;
let volumeSeries = null;
let lastBars = null;
let lastSwings = null;
let lastGaps = [];
let latestPriceLine = null;

const API_BASE = '';

// ══════════════════════════════════════════════════════════════════
// 工具
// ══════════════════════════════════════════════════════════════════

function setStatus(msg) { document.getElementById('status-text').textContent = msg; }
function showNoData(show) { document.getElementById('no-data').style.display = show ? 'block' : 'none'; }

function parseTime(isoStr) {
    if (!isoStr) return 0;
    let s = isoStr;
    if (!s.endsWith('Z') && !s.includes('+') && !s.includes('-', 10)) s += 'Z';
    return Math.floor(new Date(s).getTime() / 1000);
}

function fmtTime(isoStr) {
    if (!isoStr) return '-';
    return isoStr.slice(5, 16).replace('T', ' ');
}

function fmtPrice(p) { return p != null ? Number(p).toFixed(2) : '-'; }

async function fetchJSON(url) {
    const r = await fetch(url);
    if (!r.ok) throw new Error(`HTTP ${r.status}`);
    return r.json();
}

// ══════════════════════════════════════════════════════════════════
// 初始化
// ══════════════════════════════════════════════════════════════════

document.addEventListener('DOMContentLoaded', () => {
    createChart();
    document.getElementById('btn-refresh').addEventListener('click', loadAll);
    document.getElementById('sel-timeframe').addEventListener('change', loadAll);
    document.getElementById('inp-symbol').addEventListener('keydown', e => { if (e.key === 'Enter') loadAll(); });
    document.getElementById('chk-swing').addEventListener('change', renderAllMarkers);
    loadAll();
});

function createChart() {
    const container = document.getElementById('chart-container');
    chart = LightweightCharts.createChart(container, {
        width: container.clientWidth,
        height: container.clientHeight,
        layout: { background: { type: 'solid', color: '#1a1a2e' }, textColor: '#888' },
        grid: { vertLines: { color: '#0f346022' }, horzLines: { color: '#0f346022' } },
        crosshair: { mode: LightweightCharts.CrosshairMode.Normal },
        timeScale: { timeVisible: true, secondsVisible: false, borderColor: '#0f3460' },
        rightPriceScale: { borderColor: '#0f3460' },
    });

    candleSeries = chart.addCandlestickSeries({
        upColor: '#34d399', downColor: '#fb7185',
        borderUpColor: '#34d399', borderDownColor: '#fb7185',
        wickUpColor: '#34d399', wickDownColor: '#fb7185',
    });

    volumeSeries = chart.addHistogramSeries({
        priceFormat: { type: 'volume' },
        priceScaleId: 'vol',
        scaleMargins: { top: 0.85, bottom: 0 },
    });

    chart.subscribeCrosshairMove(onCrosshairMove);
    container.addEventListener('dblclick', () => chart.timeScale().fitContent());

    new ResizeObserver(() => {
        chart.applyOptions({ width: container.clientWidth, height: container.clientHeight });
    }).observe(container);
}

// ══════════════════════════════════════════════════════════════════
// Crosshair → Info Bar
// ══════════════════════════════════════════════════════════════════

function onCrosshairMove(param) {
    if (!param || !param.time || !lastBars) { resetInfoBar(); return; }

    const data = param.seriesData.get(candleSeries);
    if (!data) { resetInfoBar(); return; }

    const o = data.open, h = data.high, l = data.low, c = data.close;
    const isUp = c >= o;
    const cls = isUp ? 'val-up' : 'val-down';

    document.getElementById('info-o').className = cls;
    document.getElementById('info-o').textContent = fmtPrice(o);
    document.getElementById('info-h').className = cls;
    document.getElementById('info-h').textContent = fmtPrice(h);
    document.getElementById('info-l').className = cls;
    document.getElementById('info-l').textContent = fmtPrice(l);
    document.getElementById('info-c').className = cls;
    document.getElementById('info-c').textContent = fmtPrice(c);

    const change = c - o;
    const changePct = o !== 0 ? (change / o * 100) : 0;
    const changeEl = document.getElementById('info-change');
    changeEl.className = 'info-change ' + cls;
    changeEl.textContent = `${change >= 0 ? '+' : ''}${fmtPrice(change)} (${changePct >= 0 ? '+' : ''}${changePct.toFixed(2)}%)`;

    const volData = param.seriesData.get(volumeSeries);
    document.getElementById('info-vol').textContent = volData ? `Vol ${volData.value.toLocaleString()}` : '';

    // Time
    const d = new Date(param.time * 1000);
    document.getElementById('info-time').textContent =
        `${d.getUTCFullYear()}-${String(d.getUTCMonth()+1).padStart(2,'0')}-${String(d.getUTCDate()).padStart(2,'0')} ` +
        `${String(d.getUTCHours()).padStart(2,'0')}:${String(d.getUTCMinutes()).padStart(2,'0')}`;

    // Swing info: 如果当前 bar 有 swing 标记
    updateSwingInfo(param.time);
}

function resetInfoBar() {
    ['info-o','info-h','info-l','info-c'].forEach(id => {
        const el = document.getElementById(id);
        el.textContent = '-'; el.className = 'val-neutral';
    });
    document.getElementById('info-change').textContent = '';
    document.getElementById('info-vol').textContent = '';
    document.getElementById('info-time').textContent = '-';
    document.getElementById('info-swing').textContent = '';
}

function updateSwingInfo(time) {
    const el = document.getElementById('info-swing');
    if (!lastSwings || lastSwings.length === 0) { el.textContent = ''; return; }

    // 找当前时间对应的 swing
    const matched = lastSwings.filter(s => parseTime(s.bar_time) === time);
    if (matched.length === 0) { el.textContent = ''; return; }

    const parts = matched.map(s => {
        const label = s.type === 'HIGH' ? 'SH' : 'SL';
        return `${label} ${fmtPrice(s.price)} str=${s.strength || 1}`;
    });
    el.textContent = parts.join(' | ');
}

// ══════════════════════════════════════════════════════════════════
// 加载数据
// ══════════════════════════════════════════════════════════════════

async function loadAll() {
    const symbol = document.getElementById('inp-symbol').value.trim();
    const timeframe = document.getElementById('sel-timeframe').value;
    const limit = document.getElementById('inp-limit').value || 500;

    if (!symbol) { setStatus('Symbol required'); return; }

    setStatus('Loading...');
    showNoData(false);

    const t0 = performance.now();

    try {
        // 并行请求 bars 和 swings
        const [bars, swings] = await Promise.all([
            fetchJSON(`${API_BASE}/api/cm/bars?symbol=${encodeURIComponent(symbol)}&timeframe=${timeframe}&limit=${limit}`),
            fetchJSON(`${API_BASE}/api/cm/swings?symbol=${encodeURIComponent(symbol)}&timeframe=${timeframe}&limit=30`),
        ]);

        const latency = Math.round(performance.now() - t0);

        if (!bars || bars.length === 0) {
            candleSeries.setData([]);
            volumeSeries.setData([]);
            showNoData(true);
            setStatus('No data');
            updateStats(0, 0, '-', latency);
            return;
        }

        lastBars = bars;
        lastSwings = swings || [];

        // K线
        candleSeries.setData(bars.map(b => ({
            time: parseTime(b.bar_time), open: b.open, high: b.high, low: b.low, close: b.close,
        })));

        // Volume
        volumeSeries.setData(bars.map(b => ({
            time: parseTime(b.bar_time),
            value: b.volume || 0,
            color: b.close >= b.open ? '#34d39933' : '#fb718533',
        })));

        chart.timeScale().fitContent();

        // Latest price line
        updateLatestPriceLine(bars);

        // Gap + Swing markers
        lastGaps = detectGaps(bars, timeframe);
        renderAllMarkers();

        // Info bar header
        document.getElementById('info-symbol').textContent = symbol;
        document.getElementById('info-tf').textContent = timeframe;

        // Stats
        const lastBar = bars[bars.length - 1];
        updateStats(bars.length, lastGaps.length, fmtTime(lastBar.bar_time), latency);

        setStatus(`${symbol} / ${timeframe} | ${bars.length} bars | ${latency}ms`);
    } catch (e) {
        showNoData(true);
        setStatus('Error: ' + e.message);
    }
}

// ══════════════════════════════════════════════════════════════════
// Markers: Gap + Swing 合并渲染
// ══════════════════════════════════════════════════════════════════

function renderAllMarkers() {
    const markers = [];
    const seenKeys = new Set();

    // ─── Gap markers ───
    lastGaps.forEach(g => {
        const t = parseTime(g.to);
        const key = `GAP|${t}`;
        if (!seenKeys.has(key)) {
            seenKeys.add(key);
            markers.push({
                time: t,
                position: 'aboveBar',
                color: '#666',
                shape: 'square',
                text: `${g.hours}h`,
                size: 0,
            });
        }
    });

    // ─── Swing markers (if enabled) ───
    const swingEnabled = document.getElementById('chk-swing').checked;
    if (swingEnabled && lastSwings && lastSwings.length > 0 && lastBars && lastBars.length > 0) {
        // 过滤: 只显示在当前 bars 时间范围内的 swing
        const barStartTime = parseTime(lastBars[0].bar_time);
        const barEndTime = parseTime(lastBars[lastBars.length - 1].bar_time);

        lastSwings.forEach(s => {
            const t = parseTime(s.bar_time);
            if (t < barStartTime || t > barEndTime) return;

            // 去重: 同一 bar_time + type 只显示一个
            const key = `SW|${t}|${s.type}`;
            if (seenKeys.has(key)) return;
            seenKeys.add(key);

            const isHigh = s.type === 'HIGH';
            markers.push({
                time: t,
                position: isHigh ? 'aboveBar' : 'belowBar',
                color: isHigh ? '#fbbf24' : '#818cf8',
                shape: isHigh ? 'arrowDown' : 'arrowUp',
                text: isHigh ? 'SH' : 'SL',
                size: 1,
            });
        });
    }

    // Lightweight Charts 要求按时间排序
    markers.sort((a, b) => a.time - b.time);
    candleSeries.setMarkers(markers);

    // 更新底部 gap 详情
    displayGapDetail();
}

// ══════════════════════════════════════════════════════════════════
// Gap 检测
// ══════════════════════════════════════════════════════════════════

function detectGaps(bars, timeframe) {
    const tfMinutes = { '1m': 1, '5m': 5, '15m': 15, '30m': 30, '1h': 60 }[timeframe] || 1;
    const gaps = [];

    for (let i = 1; i < bars.length; i++) {
        const prevMs = new Date(bars[i-1].bar_time + (bars[i-1].bar_time.includes('Z') ? '' : 'Z')).getTime();
        const currMs = new Date(bars[i].bar_time + (bars[i].bar_time.includes('Z') ? '' : 'Z')).getTime();
        const diffMin = (currMs - prevMs) / 60000;

        if (diffMin > tfMinutes * 1.5) {
            gaps.push({
                from: bars[i-1].bar_time,
                to: bars[i].bar_time,
                hours: Math.round(diffMin / 60 * 10) / 10,
            });
        }
    }
    return gaps;
}

function displayGapDetail() {
    const el = document.getElementById('gap-detail');
    if (lastGaps.length === 0) { el.textContent = ''; return; }
    el.innerHTML = lastGaps.map(g => {
        const from = g.from.slice(5, 16).replace('T', ' ');
        const to = g.to.slice(5, 16).replace('T', ' ');
        return `<span class="gap-item">${from} → ${to} (<span>${g.hours}h</span>)</span>`;
    }).join('');
}

// ══════════════════════════════════════════════════════════════════
// Latest Price Line
// ══════════════════════════════════════════════════════════════════

function updateLatestPriceLine(bars) {
    if (latestPriceLine) {
        try { candleSeries.removePriceLine(latestPriceLine); } catch(e) {}
        latestPriceLine = null;
    }
    if (!bars || bars.length === 0) return;

    const last = bars[bars.length - 1];
    latestPriceLine = candleSeries.createPriceLine({
        price: last.close,
        color: last.close >= last.open ? '#34d399' : '#fb7185',
        lineWidth: 1,
        lineStyle: LightweightCharts.LineStyle.Dotted,
        axisLabelVisible: true,
        title: '',
    });
}

// ══════════════════════════════════════════════════════════════════
// 底部统计
// ══════════════════════════════════════════════════════════════════

function updateStats(barCount, gapCount, lastTime, latencyMs) {
    document.getElementById('stat-bars').textContent = barCount;
    document.getElementById('stat-gaps').textContent = gapCount;
    document.getElementById('stat-last').textContent = lastTime;
    document.getElementById('stat-latency').textContent = `${latencyMs}ms`;
}
