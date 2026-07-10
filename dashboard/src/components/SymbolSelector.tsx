interface SymbolSelectorProps {
    currentSymbol: string;
    onSymbolChange: (symbol: string) => void;
}

const SYMBOLS = [
    "MES\\U26.CM",
    "MNQ\\U26.CM",
    "AAPL.BL",
    "NVDA.BL",
    "TSLA.BL"
];

export default function SymbolSelector({ currentSymbol, onSymbolChange }: SymbolSelectorProps) {
    return (
        <div style={{ display: 'flex', alignItems: 'center', gap: '10px', padding: '10px', background: '#f8f9fa', borderBottom: '1px solid #e0e0e0' }}>
            <label htmlFor="symbol-select" style={{ fontWeight: 'bold', color: '#333' }}>Symbol:</label>
            <select
                id="symbol-select"
                value={currentSymbol}
                onChange={(e) => onSymbolChange(e.target.value)}
                style={{ padding: '5px 10px', fontSize: '14px', borderRadius: '4px', border: '1px solid #ccc' }}
            >
                {SYMBOLS.map(sym => (
                    <option key={sym} value={sym}>{sym}</option>
                ))}
            </select>
        </div>
    );
}