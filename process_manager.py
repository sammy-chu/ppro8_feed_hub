"""
进程管理模块
============
使用 subprocess.Popen 管理子进程，每个进程有独立的后台线程持续采集
stdout/stderr 日志到 deque(maxlen=500) 缓冲区。

用法:
    from process_manager import ProcessManager

    pm = ProcessManager()
    pm.start("hub", ["python", "ppro8_feed_hub.py"])
    pm.start("printer", ["python", "intra_spread_trade_printer.py", "--watch", "1"])

    print(pm.status("hub"))        # {'name': 'hub', 'running': True, 'pid': 12345, ...}
    print(pm.get_logs("hub", 20))  # 最近 20 行日志
    pm.stop("hub")
    pm.restart("hub")

Streamlit 集成:
    import streamlit as st
    from process_manager import ProcessManager

    if "pm" not in st.session_state:
        st.session_state.pm = ProcessManager()
    pm = st.session_state.pm
"""

import subprocess
import sys
import threading
import time
import os
from collections import deque
from typing import Dict, List, Optional, Union


_STOP_TIMEOUT = 5  # terminate() 后等待优雅退出的秒数


class ProcessManager:
    """管理多个子进程的生命周期与日志采集。"""

    def __init__(self):
        self._processes: Dict[str, subprocess.Popen] = {}    # name -> Popen
        self._logs:     Dict[str, deque]          = {}       # name -> deque(maxlen=500)
        self._threads:  Dict[str, threading.Thread] = {}     # name -> reader thread
        self._lock = threading.Lock()

    # ------------------------------------------------------------------
    # 公开方法
    # ------------------------------------------------------------------

    def start(self, name: str, cmd: Union[List[str], str]) -> None:
        """启动一个子进程。

        Args:
            name: 进程别名，用于后续 stop/restart/status 引用。
            cmd:  命令行，可以是列表 (推荐) 或字符串 (shell=True)。
        """
        with self._lock:
            if name in self._processes:
                poll = self._processes[name].poll()
                if poll is None:
                    raise RuntimeError(f"进程 '{name}' 已在运行 (pid={self._processes[name].pid})")
                # 之前的进程已退出，清理旧句柄
                del self._processes[name]
                if name in self._threads:
                    self._threads[name].join(timeout=1)

            use_shell = isinstance(cmd, str)
            proc = subprocess.Popen(
                cmd,
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                shell=use_shell,
                text=True,
                bufsize=1,
            )

            self._processes[name] = proc
            self._logs[name] = deque(maxlen=500)

            t = threading.Thread(
                target=self._reader_loop, args=(name, proc), daemon=True
            )
            self._threads[name] = t
            t.start()

    def stop(self, name: str) -> None:
        """停止指定进程：先 terminate()，超时则 kill()。"""
        with self._lock:
            proc = self._processes.get(name)
            if proc is None:
                raise KeyError(f"进程 '{name}' 不存在")

        if proc.poll() is not None:
            # 已退出
            return

        proc.terminate()
        try:
            proc.wait(timeout=_STOP_TIMEOUT)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait()

    def restart(self, name: str) -> None:
        """重启进程（使用初次 start 时相同的命令）。"""
        with self._lock:
            proc = self._processes.get(name)
            if proc is None:
                raise KeyError(f"进程 '{name}' 不存在")
            cmd = proc.args

        self.stop(name)
        self.start(name, cmd)

    def status(self, name: str) -> dict:
        """查询进程状态。

        Returns:
            {
                'name': str,
                'running': bool,         # 是否仍在运行
                'crashed': bool,         # 是否异常退出 (exitcode != 0)
                'pid': int | None,
                'exitcode': int | None,
                'cmd': list | str,
                'log_lines': int,        # 已采集日志行数
            }
        """
        with self._lock:
            proc = self._processes.get(name)
            if proc is None:
                return {
                    "name": name,
                    "running": False,
                    "crashed": False,
                    "pid": None,
                    "exitcode": None,
                    "cmd": None,
                    "log_lines": 0,
                }

            poll = proc.poll()
            running = poll is None
            crashed = not running and poll != 0
            log_lines = len(self._logs.get(name, deque()))

            return {
                "name": name,
                "running": running,
                "crashed": crashed,
                "pid": proc.pid,
                "exitcode": poll,
                "cmd": proc.args,
                "log_lines": log_lines,
            }

    def status_all(self) -> List[dict]:
        """返回所有已注册进程的状态列表。"""
        with self._lock:
            return [self.status(name) for name in list(self._processes.keys())]

    def get_logs(self, name: str, n: int = 100) -> List[str]:
        """获取最近 n 行日志。

        Args:
            name: 进程别名。
            n:    返回行数，默认 100。

        Returns:
            最近 n 行日志列表（按时间顺序，最早在前）。
        """
        with self._lock:
            buf = self._logs.get(name)
            if buf is None:
                raise KeyError(f"进程 '{name}' 不存在")
            # deque 不能直接切片，转成 list
            lines = list(buf)
            return lines[-n:] if n < len(lines) else lines

    # ------------------------------------------------------------------
    # 内部方法
    # ------------------------------------------------------------------

    def _reader_loop(self, name: str, proc: subprocess.Popen) -> None:
        """后台线程：逐行读取 stdout，写入日志缓冲区，检测退出码。"""
        try:
            if proc.stdout is not None:
                for line in proc.stdout:
                    with self._lock:
                        buf = self._logs.get(name)
                        if buf is not None:
                            buf.append(line.rstrip("\n\r"))
        except Exception:
            pass  # 管道关闭等场景忽略
        finally:
            # 确保进程退出后 wait 一下让 exitcode 就绪
            try:
                proc.wait()
            except Exception:
                pass

    # ------------------------------------------------------------------
    # 序列化辅助 (Streamlit session_state 兼容)
    # ------------------------------------------------------------------

    def to_state(self) -> dict:
        """导出可序列化的状态快照（不含 subprocess.Popen 句柄）。

        用于手动持久化到 session_state 或文件。
        进程句柄本身无法序列化，所以 session_state 中直接存 ProcessManager 实例。
        该方法仅为需要纯 dict 快照的场景提供。
        """
        return {
            "processes": self.status_all(),
            "logs": {name: list(buf) for name, buf in self._logs.items()},
        }

    def __getstate__(self):
        """pickle 序列化：只保留状态信息，丢弃进程句柄。"""
        state = self.__dict__.copy()
        state["_processes"] = {}
        state["_threads"] = {}
        state["_logs"] = {k: deque(v, maxlen=500) for k, v in self._logs.items()}
        return state

    def __setstate__(self, state):
        """pickle 反序列化。"""
        self.__dict__.update(state)
        if "_processes" not in self.__dict__:
            self._processes = {}
        if "_threads" not in self.__dict__:
            self._threads = {}
        if "_lock" not in self.__dict__:
            self._lock = threading.Lock()


# ----------------------------------------------------------------------
# 模块级便捷函数
# ----------------------------------------------------------------------

_default_manager: Optional[ProcessManager] = None


def get_manager() -> ProcessManager:
    """获取全局单例 ProcessManager。"""
    global _default_manager
    if _default_manager is None:
        _default_manager = ProcessManager()
    return _default_manager
