import { API_BASE_URL } from '../config/api';

export interface ChartBar {
    time: number;
    open: number;
    high: number;
    low: number;
    close: number;
    volume: number;
}

export interface ChartResponse {
    symbol: string;
    timeframe: string;
    bars: ChartBar[];
    has_more: boolean;
}

export async function fetchBars(
    symbol: string,
    limit: number = 1000,
    before?: number
): Promise<ChartResponse> {
    const encodedSymbol = encodeURIComponent(symbol);
    let url = `${API_BASE_URL}/api/chart/bars?symbol=${encodedSymbol}&limit=${limit}`;
    
    if (before) {
        url += `&before=${before}`;
    }

    const response = await fetch(url);
    if (!response.ok) {
        throw new Error(`Failed to fetch chart bars: ${response.statusText}`);
    }

    const data: ChartResponse = await response.json();
    return data;
}