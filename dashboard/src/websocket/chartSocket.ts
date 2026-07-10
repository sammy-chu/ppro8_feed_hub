import { WS_BASE_URL } from '../config/api';
import { ChartBar } from '../api/chart';

export interface ChartWsMessage {
    type: string;
    symbol: string;
    data: ChartBar;
}

export class ChartSocket {
    private ws?: WebSocket;
    private reconnectTimeout?: number;
    private isIntentionallyClosed = false;

    connect(
        symbol: string,
        onMessage: (bar: ChartBar) => void
    ) {
        this.isIntentionallyClosed = false;
        // encodeURIComponent is crucial here because symbol contains backslashes like "MES\U26.CM"
        const encodedSymbol = encodeURIComponent(symbol);
        this.ws = new WebSocket(`${WS_BASE_URL}/ws/chart/${encodedSymbol}`);

        this.ws.onmessage = (event) => {
            try {
                const msg: ChartWsMessage = JSON.parse(event.data);
                if (msg.type === 'bar' && msg.data) {
                    onMessage(msg.data);
                }
            } catch (err) {
                console.error("Failed to parse websocket message", err);
            }
        };

        this.ws.onclose = () => {
            console.log("socket closed");
            if (!this.isIntentionallyClosed) {
                this.reconnectTimeout = window.setTimeout(() => {
                    this.connect(symbol, onMessage);
                }, 3000);
            }
        };

        this.ws.onerror = (error) => {
            console.error("WebSocket error", error);
        };
    }

    close() {
        this.isIntentionallyClosed = true;
        if (this.reconnectTimeout) {
            clearTimeout(this.reconnectTimeout);
        }
        this.ws?.close();
    }
}