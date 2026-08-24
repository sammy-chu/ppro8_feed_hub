"""
PPro8 数据采集系统 - Streamlit 控制台
======================================
使用 process_manager.py 管理所有子进程的启动/停止/重启/日志查看。

用法:
    streamlit run dashboard.py
"""

import streamlit as st
import time
import sys
import os
from collections import OrderedDict
from process_manager import ProcessManager

# ---------------------------------------------------------------------------
# 页面配置
# ---------------------------------------------------------------------------
st.set_page_config(
    page_title="PPro8 Dashboard",
    page_icon="📡",
    layout="wide",
)

# ---------------------------------------------------------------------------
# 进程注册表:  (name, cmd_parts, has_file_param)
# cmd_parts 不含 "python" 前缀，由 _build_cmd() 自动拼接
# ---------------------------------------------------------------------------
PROCESS_GROUPS: OrderedDict[str, list[tuple[str, list[str], bool]]] = OrderedDict([
    ("核心（必须先启动）", [
        ("ppro8_feed_hub",          ["ppro8_feed_hub.py",          "--file", "{file}"], True),
    ]),
    ("入库程序", [
        ("ppro8_last_price_writer", ["ppro8_last_price_writer.py", "--file", "{file}"], True),
        ("tos_trades_writer",       ["tos_trades_writer.py",       "--file", "{file}"], True),
        ("l1_quote_writer",         ["l1_quote_writer.py",         "--file", "{file}"], True),
        ("ohlc_writer_hub",         ["ohlc_writer_hub.py",         "--file", "{file}"], True),
        ("minute_bars_recorder",    ["minute_bars_recorder.py",    "--file", "{file}"], True),
        ("l2_orderbook_writer",     ["l2_orderbook_writer.py",     "--file", "{file}"], True),
        ("回放会话采集(TR)",       ["replay_session_writer.py",   "--file", "{file}",
                                    "--spool-dir", "spool_tr"], True),
        ("回放会话采集(BL)",       ["replay_session_writer.py",   "--file", "{file}",
                                    "--table", "market_data.replay_session_bl",
                                    "--spool-dir", "spool_bl",
                                    "--tz", "Asia/Shanghai", "--session-end", "16:00"], True),
    ]),
    ("检测程序", [
        ("active_trading_detector", ["active_trading_detector.py", "--file", "{file}"], True),
        ("volume_surge_detector",   ["volume_surge_detector.py",   "--file", "{file}"], True),
        ("l2_alert_writer_hub",     ["l2_alert_writer_hub.py",     "--file", "{file}"], True),
        ("scanner_main",            ["-m", "scanner.main"], False),
    ]),
    ("诊断工具（一次性）", [
        ("redis_diagnose",        ["redis_diagnose.py"],        False),
        ("ppro8_status",          ["ppro8_status.py"],          False),
        ("run_daily_stock_tasks", ["run_daily_stock_tasks.py"], False),
    ]),
    ("终端打印（可选）", [
        ("l2_book_printer",            ["l2_book_printer.py",            "--file", "{file}", "--watch", "1"], True),
        ("slip_trade_printer",         ["slip_trade_printer.py",         "--file", "{file}", "--watch", "1"], True),
        ("intra_spread_trade_printer", ["intra_spread_trade_printer.py", "--file", "{file}", "--watch", "1"], True),
    ]),
])

# 收集所有进程名 → group 的映射
_NAME_TO_GROUP: dict[str, str] = {}
for _grp, _procs in PROCESS_GROUPS.items():
    for _name, _cmd, _has_file in _procs:
        _NAME_TO_GROUP[_name] = _grp

ALL_NAMES = list(_NAME_TO_GROUP.keys())

# 工作目录（脚本所在目录）
WORK_DIR = os.path.dirname(os.path.abspath(__file__))


# ---------------------------------------------------------------------------
# 辅助函数
# ---------------------------------------------------------------------------

def _build_cmd(name: str, cmd_parts: list[str], file_name: str, extra_args: str) -> list[str]:
    """组装最终的 subprocess 命令列表。"""
    parts = [p.replace("{file}", file_name) for p in cmd_parts]
    cmd = [sys.executable] + parts
    if extra_args.strip():
        cmd.extend(extra_args.strip().split())
    return cmd


def _status_light(status: dict) -> str:
    """返回状态灯 emoji + 文本标签。"""
    if status["running"]:
        return "🟢 running"
    elif status["crashed"]:
        return f"🔴 crashed (exit={status['exitcode']})"
    else:
        return "⚫ stopped"


def _status_color(status: dict) -> str:
    if status["running"]:
        return "green"
    elif status["crashed"]:
        return "red"
    return "gray"


# ---------------------------------------------------------------------------
# Session State 初始化
# ---------------------------------------------------------------------------

if "pm" not in st.session_state:
    st.session_state.pm = ProcessManager()

if "extra_args" not in st.session_state:
    st.session_state.extra_args = {name: "" for name in ALL_NAMES}

if "last_action" not in st.session_state:
    st.session_state.last_action = ""

pm: ProcessManager = st.session_state.pm


# ===========================================================================
# 回调函数（供按钮 on_click 使用）
# ===========================================================================

def _mark_interaction():
    """标记本次 rerun 由用户交互触发，跳过底部的自动 st.rerun()。"""
    st.session_state.skip_auto_rerun = True


def _cb_batch_start():
    _mark_interaction()
    groups_to_start = ["核心（必须先启动）", "入库程序", "检测程序"]
    file_name = st.session_state.get("sidebar_file", "BL.txt")
    for grp_name in groups_to_start:
        for name, cmd_parts, has_file in PROCESS_GROUPS[grp_name]:
            cmd = _build_cmd(name, cmd_parts, file_name,
                             st.session_state.extra_args.get(name, ""))
            try:
                pm.start(name, cmd)
            except RuntimeError:
                pass
    st.session_state.last_action = "已批量启动"


def _cb_batch_stop():
    _mark_interaction()
    for name in ALL_NAMES:
        try:
            pm.stop(name)
        except KeyError:
            pass
    st.session_state.last_action = "已批量停止"


def _cb_start_printers():
    _mark_interaction()
    file_name = st.session_state.get("sidebar_file", "BL.txt")
    grp = "终端打印（可选）"
    for name, cmd_parts, has_file in PROCESS_GROUPS[grp]:
        cmd = _build_cmd(name, cmd_parts, file_name,
                         st.session_state.extra_args.get(name, ""))
        try:
            pm.start(name, cmd)
        except RuntimeError:
            pass
    st.session_state.last_action = "终端打印已启动"


def _cb_start(name: str, cmd_parts: list[str], has_file: bool):
    _mark_interaction()
    file_name = st.session_state.get("sidebar_file", "BL.txt")
    cmd = _build_cmd(name, cmd_parts, file_name,
                     st.session_state.extra_args.get(name, ""))
    try:
        pm.start(name, cmd)
        st.session_state.last_action = f"{name} 已启动"
    except RuntimeError as e:
        st.session_state.last_action = str(e)


def _cb_stop(name: str):
    _mark_interaction()
    try:
        pm.stop(name)
        st.session_state.last_action = f"{name} 已停止"
    except KeyError:
        pass


def _cb_restart(name: str, cmd_parts: list[str], has_file: bool):
    _mark_interaction()
    file_name = st.session_state.get("sidebar_file", "BL.txt")
    cmd = _build_cmd(name, cmd_parts, file_name,
                     st.session_state.extra_args.get(name, ""))
    try:
        pm.stop(name)
    except KeyError:
        pass
    pm.start(name, cmd)
    st.session_state.last_action = f"{name} 已重启"


# ---------------------------------------------------------------------------
# 侧边栏
# ---------------------------------------------------------------------------

st.sidebar.title("⚙️ 配置")

file_name = st.sidebar.text_input(
    "白名单文件", value="BL.txt", key="sidebar_file",
    on_change=_mark_interaction,
)

refresh_opts = {"1s": 1, "3s": 3, "5s": 5}
refresh_label = st.sidebar.selectbox(
    "刷新间隔", list(refresh_opts.keys()), index=1, key="sidebar_refresh_label",
    on_change=_mark_interaction,
)
refresh_interval = refresh_opts[refresh_label]

st.sidebar.divider()

# --- 全部启动 ---
st.sidebar.button(
    "▶️ 全部启动（核心 + 入库 + 检测）",
    on_click=_cb_batch_start,
    use_container_width=True,
)

# --- 全部停止 ---
st.sidebar.button(
    "⏹️ 全部停止",
    on_click=_cb_batch_stop,
    use_container_width=True,
)

st.sidebar.divider()

# --- 快捷操作：启动终端打印 ---
st.sidebar.button(
    "🖨️ 启动终端打印（3 个）",
    on_click=_cb_start_printers,
    use_container_width=True,
)

# --- 状态统计 ---
st.sidebar.divider()
st.sidebar.caption("--- 状态统计 ---")
try:
    all_statuses = pm.status_all()
    running_count = sum(1 for s in all_statuses if s["running"])
    crashed_count = sum(1 for s in all_statuses if s["crashed"])
    total_count = len(all_statuses)
    st.sidebar.metric("运行中", f"{running_count}/{total_count}")
    if crashed_count > 0:
        st.sidebar.metric("异常退出", crashed_count, delta=f"-{crashed_count}", delta_color="inverse")
except Exception:
    st.sidebar.text("暂无数据")

# 显示最近操作反馈
if st.session_state.last_action:
    st.sidebar.success(st.session_state.last_action)
    st.session_state.last_action = ""


# ---------------------------------------------------------------------------
# 主区域 Tab 切换
# ---------------------------------------------------------------------------

tab1, tab2 = st.tabs(["🔧 进程控制", "📋 实时日志"])

# =========================== Tab1: 进程控制 ===========================

with tab1:
    st.caption(f"工作目录 `{WORK_DIR}` — 文件: `{file_name}` — Python: `{sys.executable}`")

    for grp_name, procs in PROCESS_GROUPS.items():
        st.subheader(grp_name)

        # 表头
        hdr_cols = st.columns([0.05, 0.05, 0.22, 0.28, 0.10, 0.10, 0.10, 0.10])
        hdr_labels = ["", "", "程序名", "额外参数", "状态", "", "", ""]
        for col, label in zip(hdr_cols, hdr_labels):
            with col:
                if label:
                    st.caption(label)

        for name, cmd_parts, has_file in procs:
            # 获取状态
            try:
                s = pm.status(name)
            except Exception:
                s = {
                    "name": name, "running": False, "crashed": False,
                    "pid": None, "exitcode": None, "cmd": None, "log_lines": 0,
                }

            light = _status_light(s)
            color = _status_color(s)

            cols = st.columns([0.05, 0.05, 0.22, 0.28, 0.10, 0.10, 0.10, 0.10])

            # 状态灯
            with cols[0]:
                st.markdown(
                    f"<span style='font-size:18px;' title='{light}'>{light.split()[0]}</span>",
                    unsafe_allow_html=True,
                )

            # PID
            with cols[1]:
                pid_str = str(s["pid"]) if s["pid"] else "-"
                st.caption(pid_str)

            # 程序名
            with cols[2]:
                file_part = f" --file {file_name}" if has_file else ""
                display_name = name.replace("_", " ")
                st.code(f"{display_name}{file_part}", language=None)

            # 额外参数输入框
            with cols[3]:
                new_val = st.text_input(
                    "extra",
                    value=st.session_state.extra_args.get(name, ""),
                    key=f"extra_{name}",
                    label_visibility="collapsed",
                    placeholder="额外参数...",
                    on_change=_mark_interaction,
                )
                st.session_state.extra_args[name] = new_val

            # 状态文本
            with cols[4]:
                st.markdown(
                    f"<span style='color:{color};font-size:13px;font-weight:600;'>{light}</span>",
                    unsafe_allow_html=True,
                )

            # 启动按钮 — 使用 on_click 回调
            with cols[5]:
                st.button(
                    "▶ 启动",
                    key=f"start_{name}",
                    on_click=_cb_start,
                    args=(name, cmd_parts, has_file),
                )

            # 停止按钮
            with cols[6]:
                st.button(
                    "⏹ 停止",
                    key=f"stop_{name}",
                    disabled=not s["running"],
                    on_click=_cb_stop,
                    args=(name,),
                )

            # 重启按钮
            with cols[7]:
                st.button(
                    "↻ 重启",
                    key=f"restart_{name}",
                    on_click=_cb_restart,
                    args=(name, cmd_parts, has_file),
                )

        st.divider()


# =========================== Tab2: 实时日志 ===========================

with tab2:
    log_col1, log_col2 = st.columns([0.25, 0.75])

    with log_col1:
        st.subheader("选择进程")
        all_names_sorted = sorted(ALL_NAMES)
        selected_name = st.selectbox(
            "进程",
            all_names_sorted,
            key="log_selector",
            label_visibility="collapsed",
            on_change=_mark_interaction,
        )
        lines_to_show = st.slider(
            "显示行数", 20, 500, 100, 20, key="log_lines_slider",
            on_change=_mark_interaction,
        )

    with log_col2:
        st.subheader(f"日志: `{selected_name}`")

        if selected_name:
            try:
                logs = pm.get_logs(selected_name, n=lines_to_show)
            except KeyError:
                logs = []
            log_text = "\n".join(logs) if logs else "（尚无日志，请先启动该进程）"
            st.code(log_text, language="text", line_numbers=False)

    # 日志统计卡
    st.divider()
    meta_cols = st.columns(4)
    for i, name in enumerate(all_names_sorted):
        col_idx = i % 4
        with meta_cols[col_idx]:
            try:
                s = pm.status(name)
                log_count = s["log_lines"]
                light_char = _status_light(s).split()[0]
                st.caption(f"{light_char} {name}: {log_count} 行")
            except Exception:
                st.caption(f"⚫ {name}: -")


# ---------------------------------------------------------------------------
# 自动刷新
# ---------------------------------------------------------------------------
# st.rerun() 在首次脚本编译阶段（浏览器未连接时）被调用会导致进程崩溃。
# 因此首次渲染只显示页面、不触发 rerun。自动刷新循环从浏览器连接后的
# 第二次渲染开始生效，用户的任意操作也会触发 rerun。
#
# 流程：
#   第1次渲染（编译阶段） → 设置 _rendered_once，不调 st.rerun()
#   第2次渲染（浏览器连接/用户操作） → 正常进入自动刷新循环

st.divider()

if not st.session_state.get("_rendered_once"):
    st.session_state._rendered_once = True
    st.caption(
        f"⏱ 页面就绪 · {time.strftime('%H:%M:%S')} · "
        f"点击任意按钮或等待浏览器自动刷新以启动定时刷新"
    )

elif st.session_state.get("skip_auto_rerun"):
    st.session_state.skip_auto_rerun = False
    st.caption(f"⏱ 已刷新 · {time.strftime('%H:%M:%S')} · {refresh_interval}s 后自动刷新")

else:
    st.caption(f"⏱ 每 {refresh_interval}s 自动刷新 · {time.strftime('%H:%M:%S')}")
    time.sleep(refresh_interval)
    st.rerun()
