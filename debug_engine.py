import sys
import scanner.engine
from scanner.scanners.breakout import BreakoutScanner
from scanner.scanners.range import RangeScanner

print("Starting...")
engine = scanner.engine.ScannerEngine()
engine.register_scanner(BreakoutScanner())
engine.register_scanner(RangeScanner())
engine.run()
print("Finished?!")
