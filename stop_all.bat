@echo off
chcp 65001 >nul
title PPro8 Feed Hub - 一键停止

echo ========================================
echo   PPro8 Feed Hub  一键停止
echo   正在终止所有相关 Python 进程...
echo ========================================
echo.

REM 按窗口标题逐个关闭
taskkill /FI "WINDOWTITLE eq l1_quote_writer*" /F >nul 2>&1
taskkill /FI "WINDOWTITLE eq ppro8_last_price_writer*" /F >nul 2>&1
taskkill /FI "WINDOWTITLE eq ohlc_writer_hub*" /F >nul 2>&1
taskkill /FI "WINDOWTITLE eq minute_bars_recorder*" /F >nul 2>&1
taskkill /FI "WINDOWTITLE eq l2_orderbook_writer*" /F >nul 2>&1
taskkill /FI "WINDOWTITLE eq tos_trades_writer*" /F >nul 2>&1
taskkill /FI "WINDOWTITLE eq active_trading_detector*" /F >nul 2>&1
taskkill /FI "WINDOWTITLE eq l2_alert_writer_hub*" /F >nul 2>&1
taskkill /FI "WINDOWTITLE eq minute_indicator_calculator*" /F >nul 2>&1
taskkill /FI "WINDOWTITLE eq intra_spread_trade_printer*" /F >nul 2>&1
taskkill /FI "WINDOWTITLE eq slip_trade_printer*" /F >nul 2>&1

echo.
echo   全部进程已停止
echo ========================================
pause
