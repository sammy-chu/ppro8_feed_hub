import { useState } from 'react';
import CandleChart from './components/Chart/CandleChart';
import SymbolSelector from './components/SymbolSelector';

function App() {
  const [symbol, setSymbol] = useState("MES\\U26.CM");

  return (
    <div style={{ display: 'flex', flexDirection: 'column', height: '100vh', boxSizing: 'border-box' }}>
      <SymbolSelector currentSymbol={symbol} onSymbolChange={setSymbol} />
      <div style={{ flex: 1, position: 'relative' }}>
        <CandleChart symbol={symbol} />
      </div>
    </div>
  )
}

export default App