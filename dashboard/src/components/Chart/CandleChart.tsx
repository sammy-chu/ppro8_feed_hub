import { useEffect, useRef } from 'react';
import { createChart, IChartApi } from 'lightweight-charts';
import { fetchBars } from '../../api/chart';
import { UP_COLOR, DOWN_COLOR } from './chartTheme';
import { ChartSocket } from '../../websocket/chartSocket';

interface CandleChartProps {
    symbol: string;
}

export default function CandleChart({ symbol }: CandleChartProps) {
    const chartContainerRef = useRef<HTMLDivElement>(null);
    const chartRef = useRef<IChartApi | null>(null);

    useEffect(() => {
        if (!chartContainerRef.current) return;

        // 初始化图表
        const chart = createChart(chartContainerRef.current, {
            layout: {
                background: { color: '#ffffff' },
                textColor: '#333',
            },
            grid: {
                vertLines: { color: '#f0f3fa' },
                horzLines: { color: '#f0f3fa' },
            },
            width: chartContainerRef.current.clientWidth,
            height: chartContainerRef.current.clientHeight,
        });

        chartRef.current = chart;

        const candleSeries = chart.addCandlestickSeries({
            upColor: UP_COLOR,
            downColor: DOWN_COLOR,
            borderVisible: false,
            wickUpColor: UP_COLOR,
            wickDownColor: DOWN_COLOR,
        });

        const volumeSeries = chart.addHistogramSeries({
            priceFormat: {
                type: 'volume',
            },
            priceScaleId: '', // set as an overlay by setting a blank priceScaleId
        });

        chart.priceScale('').applyOptions({
            scaleMargins: {
                top: 0.8, // highest point of the series will be at 80% of the window
                bottom: 0,
            },
        });

        // 窗口自适应处理
        const resizeObserver = new ResizeObserver((entries) => {
            if (entries.length === 0 || entries[0].target !== chartContainerRef.current) return;
            const newRect = entries[0].contentRect;
            chart.applyOptions({ width: newRect.width, height: newRect.height });
        });

        resizeObserver.observe(chartContainerRef.current);

        // 加载数据
        let barsCache: any[] = [];
        let loadingMore = false;
        let hasMore = true;

        const loadData = async (before?: number) => {
            if (loadingMore || !hasMore) return;
            loadingMore = true;
            try {
                const res = await fetchBars(symbol, 1000, before);
                hasMore = res.has_more;
                
                barsCache = [...res.bars, ...barsCache];
                
                // @ts-ignore
                candleSeries.setData(barsCache);
                
                const volumeData = barsCache.map((bar) => ({
                    time: bar.time,
                    value: bar.volume,
                    color: bar.close >= bar.open ? UP_COLOR : DOWN_COLOR,
                }));
                // @ts-ignore
                volumeSeries.setData(volumeData);
            } catch (err) {
                console.error(err);
            } finally {
                loadingMore = false;
            }
        };

        // 初始加载
        loadData();

        // 历史分页加载
        chart.timeScale().subscribeVisibleLogicalRangeChange((logicalRange) => {
            if (logicalRange !== null && logicalRange.from < 10) {
                // 如果最老的K线靠近视口左侧边缘，加载更多
                if (!loadingMore && hasMore && barsCache.length > 0) {
                    const oldestTime = barsCache[0].time;
                    loadData(oldestTime);
                }
            }
        });

        // 建立 WebSocket 实时连接
        const socket = new ChartSocket();
        socket.connect(symbol, (bar) => {
            // @ts-ignore
            candleSeries.update(bar);
            
            const volumeBar = {
                time: bar.time,
                value: bar.volume,
                color: bar.close >= bar.open ? UP_COLOR : DOWN_COLOR,
            };
            // @ts-ignore
            volumeSeries.update(volumeBar);
        });

        // 清理逻辑，防止HMR导致zombie series
        return () => {
            socket.close();
            chart.timeScale().unsubscribeVisibleLogicalRangeChange(() => {});
            resizeObserver.disconnect();
            chart.remove();
        };
    }, [symbol]);

    return (
        <div 
            ref={chartContainerRef} 
            style={{ width: '100%', height: '100%', minHeight: '600px' }} 
        ></div>

    );
}