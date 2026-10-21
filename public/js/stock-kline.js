/**
 * Stock K-Line · Realtime (TradingView / Lightweight Charts)
 *
 * 历史: GET /api/stock/bars       → 一次性拉取 candlestick + volume (+ vwap)
 * 实时: GET /api/stock/stream     → SSE, minute_bars_recorder 每关一根bar就推送
 *        前端把 1m bar 聚合进当前 timeframe 的 bucket, 增量 series.update()
 * Gap : 检测数据空档并标记
 * Info: crosshair 移动更新 OHLCV / change / vol / vwap
 */

// ══════════════════════════════════════════════════════════════════
// 全局状态
// ══════════════════════════════════════════════════════════════════

let chart = null;
let candleSeries = null;
let volumeSeries = null;
let vwapSeries = null;

let currentSymbol = '';
let currentTimeframe = '1m';

// bucketSec(对齐后的秒) -> { time, open, high, low, close, volume, vwap }
let barMap = new Map();
// 有序的 bucket 时间数组(升序)
let barTimes = [];
let lastGaps = [];
let latestPriceLine = null;

let evtSource = null;

const API_BASE = '';
const TF_MINUTES = { '1m': 1, '5m': 5, '15m': 15, '30m': 30, '1h': 60 };

const UP = '#26a69a';
const DOWN = '#ef5350';
const VWAP_COLOR = '#f0b90b';

// ══════════════════════════════════════════════════════════════════
// 工具
// ══════════════════════════════════════════════════════════════════

function setStatus(msg) { document.getElementById('status-text').textContent = msg; }
function showNoData(show) { document.getElementById('no-data').style.display = show ? 'block' : 'none'; }

function parseTime(isoStr) {
    if (!isoStr) return 0;
    let s = isoStr;
    // recorder 写的是 naive 本地时间, 与历史接口一致; 统一按 UTC 解析保证轴一致
    if (!s.endsWith('Z') && !s.includes('+') && !s.includes('-', 10)) s += 'Z';
    return Math.floor(new Date(s).getTime() / 1000);
}

function alignBucket(unixSec, tfMin) {
    const size = tfMin * 60;
    return Math.floor(unixSec / size) * size;
}

function fmtClock(unixSec) {
    const d = new Date(unixSec * 1000);
    const p = n => String(n).padStart(2, '0');
    return `${d.getUTCFullYear()}-${p(d.getUTCMonth() + 1)}-${p(d.getUTCDate())} ` +
           `${p(d.getUTCHours())}:${p(d.getUTCMinutes())}`;
}

function fmtPrice(p) { return p != null && !isNaN(p) ? Number(p).toFixed(2) : '-'; }

async function fetchJSON(url) {
    const r = await fetch(url);
    if (!r.ok) throw new Error(`HTTP ${r.status}`);
    return r.json();
}

function getTimeframe() {
    const active = document.querySelector('#tf-group .tf-btn.active');
    return active ? active.dataset.tf : '1m';
}

// ══════════════════════════════════════════════════════════════════
// 初始化
// ══════════════════════════════════════════════════════════════════

document.addEventListener('DOMContentLoaded', init);

async function init() {
    createChart();

    document.getElementById('btn-refresh').addEventListener('click', () => loadAll());
    document.getElementById('inp-symbol').addEventListener('change', () => loadAll());
    document.getElementById('inp-symbol').addEventListener('keydown', e => {
        if (e.key === 'Enter') loadAll();
    });
    document.getElementById('inp-limit').addEventListener('change', () => loadAll());

    document.querySelectorAll('#tf-group .tf-btn').forEach(btn => {
        btn.addEventListener('click', () => {
            document.querySelectorAll('#tf-group .tf-btn').forEach(b => b.classList.remove('active'));
            btn.classList.add('active');
            loadAll();
        });
    });

    document.getElementById('chk-volume').addEventListener('change', toggleVolume);
    document.getElementById('chk-vwap').addEventListener('change', () => { toggleVwap(); rebuildVwap(); });
    document.getElementById('chk-live').addEventListener('change', () => {
        if (document.getElementById('chk-live').checked) startLive();
        else stopLive();
    });

    await loadSymbols();
    await loadAll();
}

function createChart() {
    const container = document.getElementById('chart-container');
    chart = LightweightCharts.createChart(container, {
        width: container.clientWidth,
        height: container.clientHeight,
        layout: { background: { type: 'solid', color: '#131722' }, textColor: '#b2b5be' },
        grid: { vertLines: { color: '#2a2e3944' }, horzLines: { color: '#2a2e3944' } },
        crosshair: { mode: LightweightCharts.CrosshairMode.Normal },
        timeScale: { timeVisible: true, secondsVisible: false, borderColor: '#2a2e39' },
        rightPriceScale: { borderColor: '#2a2e39' },
    });

    candleSeries = chart.addCandlestickSeries({
        upColor: UP, downColor: DOWN,
        borderUpColor: UP, borderDownColor: DOWN,
        wickUpColor: UP, wickDownColor: DOWN,
    });

    volumeSeries = chart.addHistogramSeries({
        priceFormat: { type: 'volume' },
        priceScaleId: 'vol',
        scaleMargins: { top: 0.85, bottom: 0 },
    });

    vwapSeries = chart.addLineSeries({
        color: VWAP_COLOR, lineWidth: 1, priceLineVisible: false,
        lastValueVisible: false, visible: false,
        crosshairMarkerVisible: false,
    });

    chart.subscribeCrosshairMove(onCrosshairMove);
    container.addEventListener('dblclick', () => chart.timeScale().fitContent());

    new ResizeObserver(() => {
        chart.applyOptions({ width: container.clientWidth, height: container.clientHeight });
    }).observe(container);
}

function toggleVolume() {
    volumeSeries.applyOptions({ visible: document.getElementById('chk-volume').checked });
}
function toggleVwap() {
    vwapSeries.applyOptions({ visible: document.getElementById('chk-vwap').checked });
}

// ══════════════════════════════════════════════════════════════════
// 加载股票列表
// ══════════════════════════════════════════════════════════════════

async function loadSymbols() {
    try {
        const data = await fetchJSON(`${API_BASE}/api/stock/symbols`);
        const list = document.getElementById('symbol-list');
        list.innerHTML = '';
        (data.symbols || []).forEach(sym => {
            const opt = document.createElement('option');
            opt.value = sym;
            list.appendChild(opt);
        });
        const input = document.getElementById('inp-symbol');
        if (!input.value && data.symbols && data.symbols.length > 0) {
            input.value = data.symbols[0];
        }
    } catch (e) {
        setStatus('Symbols error: ' + e.message);
    }
}

// ══════════════════════════════════════════════════════════════════
// 加载历史 + 渲染
// ══════════════════════════════════════════════════════════════════

async function loadAll() {
    const symbol = document.getElementById('inp-symbol').value.trim().toUpperCase();
    const timeframe = getTimeframe();
    const limit = document.getElementById('inp-limit').value || 500;

    if (!symbol) { setStatus('Symbol required'); return; }

    currentSymbol = symbol;
    currentTimeframe = timeframe;

    setStatus('Loading...');
    showNoData(false);
    const t0 = performance.now();

    try {
        const bars = await fetchJSON(
            `${API_BASE}/api/stock/bars?symbol=${encodeURIComponent(symbol)}` +
            `&timeframe=${timeframe}&limit=${limit}`);

        const latency = Math.round(performance.now() - t0);

        // 重建内存 barMap / barTimes
        barMap = new Map();
        barTimes = [];

        if (!bars || bars.length === 0) {
            candleSeries.setData([]);
            volumeSeries.setData([]);
            vwapSeries.setData([]);
            showNoData(true);
            setStatus(`No data (${latency}ms)`);
            updateStats(0, 0, '-');
            // 即使无历史也可以订阅实时(盘中新股)
            if (document.getElementById('chk-live').checked) startLive();
            return;
        }

        bars.forEach(b => {
            const t = parseTime(b.bar_time);
            const bucket = alignBucket(t, TF_MINUTES[timeframe]);
            barMap.set(bucket, {
                time: bucket,
                open: b.open, high: b.high, low: b.low, close: b.close,
                volume: b.volume || 0,
                vwap: b.vwap != null ? b.vwap : null,
            });
        });
        barTimes = Array.from(barMap.keys()).sort((a, b) => a - b);

        renderAll();
        chart.timeScale().fitContent();

        const lastBucket = barTimes[barTimes.length - 1];
        document.getElementById('info-symbol').textContent = symbol;
        document.getElementById('info-tf').textContent = timeframe;
        updateStats(barTimes.length, lastGaps.length, fmtClock(lastBucket));
        updateLastPrice(barMap.get(lastBucket));

        setStatus(`${symbol} / ${timeframe} | ${barTimes.length} bars | ${latency}ms`);

        // 启动/重连实时
        if (document.getElementById('chk-live').checked) startLive();
        else stopLive();
    } catch (e) {
        showNoData(true);
        setStatus('Error: ' + e.message);
        console.error(e);
    }
}

// 从 barMap 全量重绘三个 series
function renderAll() {
    const candles = barTimes.map(t => {
        const b = barMap.get(t);
        return { time: t, open: b.open, high: b.high, low: b.low, close: b.close };
    });
    const vols = barTimes.map(t => {
        const b = barMap.get(t);
        return { time: t, value: b.volume || 0, color: b.close >= b.open ? UP + '66' : DOWN + '66' };
    });
    candleSeries.setData(candles);
    volumeSeries.setData(vols);
    rebuildVwap();

    updateLatestPriceLine();
    lastGaps = detectGaps();
    displayGapDetail();
}

function rebuildVwap() {
    if (!document.getElementById('chk-vwap').checked) { vwapSeries.setData([]); return; }
    const pts = [];
    barTimes.forEach(t => {
        const b = barMap.get(t);
        if (b.vwap != null && !isNaN(b.vwap)) pts.push({ time: t, value: b.vwap });
    });
    vwapSeries.setData(pts);
}

// ══════════════════════════════════════════════════════════════════
// 实时 SSE
// ══════════════════════════════════════════════════════════════════

function setLive(state, text) {
    const dot = document.getElementById('live-dot');
    dot.className = 'live-dot ' + state;   // on / off / err
    document.getElementById('live-text').textContent = text;
}

function startLive() {
    stopLive();
    if (!currentSymbol) return;

    const url = `${API_BASE}/api/stock/stream?symbols=${encodeURIComponent(currentSymbol)}`;
    setLive('off', 'connecting...');

    try {
        evtSource = new EventSource(url);
    } catch (e) {
        setLive('err', 'sse error');
        return;
    }

    evtSource.onopen = () => setLive('on', 'live');

    evtSource.onmessage = ev => {
        if (!ev.data) return;
        let bar;
        try { bar = JSON.parse(ev.data); } catch (e) { return; }
        onRealtimeBar(bar);
    };

    evtSource.addEventListener('error', () => {
        // EventSource 会自动按 retry 间隔重连
        setLive('err', 'reconnecting...');
    });
}

function stopLive() {
    if (evtSource) {
        try { evtSource.close(); } catch (e) {}
        evtSource = null;
    }
    setLive('off', 'offline');
}

function onRealtimeBar(bar) {
    if (!bar || !bar.symbol) return;
    if (bar.symbol.toUpperCase() !== currentSymbol.toUpperCase()) return;

    const t = parseTime(bar.bar_time);
    if (!t) return;
    const bucket = alignBucket(t, TF_MINUTES[currentTimeframe]);

    let b = barMap.get(bucket);
    const isNewBucket = !b;

    if (isNewBucket) {
        // 新 bucket: 以这根 1m 为起点
        b = {
            time: bucket,
            open: bar.open, high: bar.high, low: bar.low, close: bar.close,
            volume: bar.volume || 0,
            vwap: bar.vwap != null ? bar.vwap : null,
        };
        barMap.set(bucket, b);
        // 插入到有序数组
        if (barTimes.length === 0 || bucket > barTimes[barTimes.length - 1]) {
            barTimes.push(bucket);
        } else {
            // 迟到 bar, 极少见 — 二分插入保持有序
            let lo = 0, hi = barTimes.length;
            while (lo < hi) { const mid = (lo + hi) >> 1; if (barTimes[mid] < bucket) lo = mid + 1; else hi = mid; }
            barTimes.splice(lo, 0, bucket);
        }
    } else {
        // 同 bucket 内合并这根 1m
        b.high = Math.max(b.high, bar.high);
        b.low = Math.min(b.low, bar.low);
        b.close = bar.close;
        b.volume = (b.volume || 0) + (bar.volume || 0);
        if (bar.vwap != null) b.vwap = bar.vwap;   // 用最新 1m 的 vwap 近似
    }

    // 增量更新图表 (update 要求 time >= 最后一根, 迟到 bar 触发全量重绘兜底)
    const isLatest = bucket >= barTimes[barTimes.length - 1];
    if (isLatest) {
        candleSeries.update({ time: b.time, open: b.open, high: b.high, low: b.low, close: b.close });
        volumeSeries.update({ time: b.time, value: b.volume, color: b.close >= b.open ? UP + '66' : DOWN + '66' });
        if (document.getElementById('chk-vwap').checked && b.vwap != null) {
            vwapSeries.update({ time: b.time, value: b.vwap });
        }
    } else {
        renderAll();
    }

    // 更新 UI
    const lastBucket = barTimes[barTimes.length - 1];
    updateLatestPriceLine();
    updateLastPrice(barMap.get(lastBucket));
    updateStats(barTimes.length, lastGaps.length, fmtClock(lastBucket));
    const now = new Date();
    document.getElementById('stat-updated').textContent =
        `${String(now.getHours()).padStart(2,'0')}:${String(now.getMinutes()).padStart(2,'0')}:${String(now.getSeconds()).padStart(2,'0')}`;

    if (isNewBucket) { lastGaps = detectGaps(); displayGapDetail(); }
    showNoData(false);
}

// ══════════════════════════════════════════════════════════════════
// Crosshair → Info Bar
// ══════════════════════════════════════════════════════════════════

function onCrosshairMove(param) {
    if (!param || !param.time || barTimes.length === 0) { resetInfoBar(); return; }
    const data = param.seriesData.get(candleSeries);
    if (!data) { resetInfoBar(); return; }

    const o = data.open, h = data.high, l = data.low, c = data.close;
    const cls = c >= o ? 'val-up' : 'val-down';
    ['o','h','l','c'].forEach((k, i) => {
        const el = document.getElementById('info-' + k);
        el.className = cls;
        el.textContent = fmtPrice([o, h, l, c][i]);
    });

    const change = c - o;
    const pct = o !== 0 ? (change / o * 100) : 0;
    const chEl = document.getElementById('info-change');
    chEl.className = 'info-change ' + cls;
    chEl.textContent = `${change >= 0 ? '+' : ''}${fmtPrice(change)} (${pct >= 0 ? '+' : ''}${pct.toFixed(2)}%)`;

    const volData = param.seriesData.get(volumeSeries);
    document.getElementById('info-vol').textContent = volData ? `Vol ${Number(volData.value).toLocaleString()}` : '';

    const bar = barMap.get(param.time);
    document.getElementById('info-vwap').textContent =
        (bar && bar.vwap != null) ? `VWAP ${fmtPrice(bar.vwap)}` : '';

    document.getElementById('info-time').textContent = fmtClock(param.time);
}

function resetInfoBar() {
    ['o','h','l','c'].forEach(k => {
        const el = document.getElementById('info-' + k);
        el.textContent = '-'; el.className = 'val-neutral';
    });
    document.getElementById('info-change').textContent = '';
    document.getElementById('info-vol').textContent = '';
    document.getElementById('info-vwap').textContent = '';
    // 保留最新 bar 的时间
    if (barTimes.length) document.getElementById('info-time').textContent = fmtClock(barTimes[barTimes.length - 1]);
    else document.getElementById('info-time').textContent = '-';
}

function updateLastPrice(bar) {
    const el = document.getElementById('last-price');
    if (!bar) { el.textContent = ''; return; }
    el.textContent = fmtPrice(bar.close);
    el.style.color = bar.close >= bar.open ? UP : DOWN;
}

// ══════════════════════════════════════════════════════════════════
// Latest Price Line
// ══════════════════════════════════════════════════════════════════

function updateLatestPriceLine() {
    if (latestPriceLine) {
        try { candleSeries.removePriceLine(latestPriceLine); } catch (e) {}
        latestPriceLine = null;
    }
    if (barTimes.length === 0) return;
    const last = barMap.get(barTimes[barTimes.length - 1]);
    latestPriceLine = candleSeries.createPriceLine({
        price: last.close,
        color: last.close >= last.open ? UP : DOWN,
        lineWidth: 1,
        lineStyle: LightweightCharts.LineStyle.Dotted,
        axisLabelVisible: true,
        title: '',
    });
}

// ══════════════════════════════════════════════════════════════════
// Gap 检测
// ══════════════════════════════════════════════════════════════════

function detectGaps() {
    const tfMin = TF_MINUTES[currentTimeframe] || 1;
    const gaps = [];
    for (let i = 1; i < barTimes.length; i++) {
        const diffMin = (barTimes[i] - barTimes[i - 1]) / 60;
        if (diffMin > tfMin * 1.5) {
            gaps.push({
                from: barTimes[i - 1],
                to: barTimes[i],
                hours: Math.round(diffMin / 60 * 10) / 10,
            });
        }
    }
    return gaps;
}

function displayGapDetail() {
    const el = document.getElementById('gap-detail');
    if (!lastGaps.length) { el.textContent = ''; return; }
    el.innerHTML = lastGaps.slice(-12).map(g => {
        const from = fmtClock(g.from).slice(5);
        const to = fmtClock(g.to).slice(5);
        return `<span class="gap-item">${from} &rarr; ${to} (<span>${g.hours}h</span>)</span>`;
    }).join('');
}

// ══════════════════════════════════════════════════════════════════
// 底部统计
// ══════════════════════════════════════════════════════════════════

function updateStats(barCount, gapCount, lastTime) {
    document.getElementById('stat-bars').textContent = barCount;
    document.getElementById('stat-gaps').textContent = gapCount;
    document.getElementById('stat-last').textContent = lastTime;
}
