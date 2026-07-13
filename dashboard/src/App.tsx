import { useState } from 'react';
import CandleChart from './components/Chart/CandleChart';
import SymbolSelector from './components/SymbolSelector';

function App() {
  const [symbol, setSymbol] = useState("MES\\U26.CM");

  return (
    <div style={{ display: 'flex', flexDirection: 'column', height: '100vh', width: '100vw', margin: 0, padding: 0, overflow: 'hidden', background: '#f5f6fa' }}>

      <SymbolSelector currentSymbol={symbol} onSymbolChange={setSymbol} />
      <div style={{ flex: 1, position: 'relative', margin: '10px', background: '#fff', borderRadius: '4px', boxShadow: '0 2px 4px rgba(0,0,0,0.1)', overflow: 'hidden' }}>
        <CandleChart symbol={symbol} />
      </div>
    </div>

  )
}

export default App