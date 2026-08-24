import pandas as pd
import mplfinance as mpf

df = pd.read_csv(r'f:\TradingPlatform\ppro8-feed-hub\minute_bars_CSX.csv')
df['bar_time'] = pd.to_datetime(df['bar_time'])
df = df[df['synthetic'] == 'f'].copy()
df.set_index('bar_time', inplace=True)
df = df[['open','high','low','close','volume']].rename(columns={
    'open':'Open','high':'High','low':'Low','close':'Close','volume':'Volume'
})
df = df.astype(float)

mpf.plot(df, type='candle', volume=True, title='CSX.BL 2026-07-13 1min K-Line',
         style='charles', figsize=(20,8), savefig='CSX_kline.png')
print('Saved to CSX_kline.png')

