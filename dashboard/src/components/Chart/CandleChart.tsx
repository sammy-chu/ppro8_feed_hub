import { useEffect, useRef } from 'react';
import { createChart, IChartApi } from 'lightweight-charts';
import { fetchBars } from '../../api/chart';
import { UP_COLOR, DOWN_COLOR } from './chartTheme';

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
        fetchBars(symbol)
            .then((res) => {
                // @ts-ignore
                candleSeries.setData(res.bars);
                
                const volumeData = res.bars.map((bar) => ({
                    time: bar.time,
                    value: bar.volume,
                    color: bar.close >= bar.open ? UP_COLOR : DOWN_COLOR,
                }));
                // @ts-ignore
                volumeSeries.setData(volumeData);
            })
            .catch(console.error);

        // 清理逻辑，防止HMR导致zombie series
        return () => {
            resizeObserver.disconnect();
            chart.remove();
        };
    }, [symbol]);

    return (
        <div 
            ref={chartContainerRef} 
            style={{ width: '100%', height: '100%', minHeight: '600px' }} 
        />
    );
}