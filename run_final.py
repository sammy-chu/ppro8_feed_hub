import sys
from range_arb.main import run

with open('final_output.txt', 'w', encoding='utf-8') as f:
    sys.stdout = f
    sys.stderr = f
    
    class FlushFile:
        def __init__(self, f):
            self.f = f
        def write(self, x):
            self.f.write(x)
            self.f.flush()
        def flush(self):
            self.f.flush()
            
    sys.stdout = FlushFile(f)
    sys.stderr = FlushFile(f)
    
    sys.argv = ['range_arb_backtest_v2.py', '--date', '2026-07-10', '--start-time', '13:00', '--end-time', '16:00']
    run()
