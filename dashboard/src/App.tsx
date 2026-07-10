import { useEffect } from 'react';
import { fetchBars } from './api/chart';

function App() {
  useEffect(() => {
    fetchBars("MES\\U26.CM").then(console.log).catch(console.error);
  }, []);

  return (
    <div>
      <h1>Trading Dashboard</h1>
      <p>Check console for Chart API Client test</p>
    </div>
  )
}

export default App