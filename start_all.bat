@echo off
chcp 65001 >nul
title PPro8 Feed Hub - 一键启动

REM ===================================================
REM  PPro8 数据采集系统 - 一键启动脚本
REM  每个程序在独立 CMD 窗口中运行，可实时查看日志
REM ===================================================

set FILE=BL.txt
set PYTHON=python
set WORKDIR=%~dp0

echo ========================================
echo   PPro8 Feed Hub  一键启动
echo   白名单文件: %FILE%
echo   工作目录:   %WORKDIR%
echo ========================================
echo.

REM --- 入库程序 ---
echo [启动] l1_quote_writer
start "l1_quote_writer" cmd /k "cd /d %WORKDIR% && %PYTHON% l1_quote_writer.py --file %FILE%"

echo [启动] ppro8_last_price_writer
start "ppro8_last_price_writer" cmd /k "cd /d %WORKDIR% && %PYTHON% ppro8_last_price_writer.py --file %FILE%"

echo [启动] ohlc_writer_hub
start "ohlc_writer_hub" cmd /k "cd /d %WORKDIR% && %PYTHON% ohlc_writer_hub.py --file %FILE%"

echo [启动] minute_bars_recorder
start "minute_bars_recorder" cmd /k "cd /d %WORKDIR% && %PYTHON% minute_bars_recorder.py --file %FILE%"

echo [启动] l2_orderbook_writer
start "l2_orderbook_writer" cmd /k "cd /d %WORKDIR% && %PYTHON% l2_orderbook_writer.py --file %FILE%"

echo [启动] tos_trades_writer
start "tos_trades_writer" cmd /k "cd /d %WORKDIR% && %PYTHON% tos_trades_writer.py --file %FILE%"

REM --- 检测程序 ---
echo [启动] active_trading_detector
start "active_trading_detector" cmd /k "cd /d %WORKDIR% && %PYTHON% active_trading_detector.py --file %FILE%"

echo [启动] l2_alert_writer_hub
start "l2_alert_writer_hub" cmd /k "cd /d %WORKDIR% && %PYTHON% l2_alert_writer_hub.py --file %FILE%"

REM --- 指标计算 ---
echo [启动] minute_indicator_calculator
start "minute_indicator_calculator" cmd /k "cd /d %WORKDIR% && %PYTHON% minute_indicator_calculator.py --file %FILE%"

REM --- 终端打印 ---
echo [启动] intra_spread_trade_printer
start "intra_spread_trade_printer" cmd /k "cd /d %WORKDIR% && %PYTHON% intra_spread_trade_printer.py --file %FILE% --watch 1"

echo [启动] slip_trade_printer
start "slip_trade_printer" cmd /k "cd /d %WORKDIR% && %PYTHON% slip_trade_printer.py --file %FILE% --watch 1"

echo.
echo ========================================
echo   全部 11 个程序已启动
echo   每个程序运行在独立窗口中
echo   关闭窗口即可停止对应程序
echo ========================================
echo.
pause
