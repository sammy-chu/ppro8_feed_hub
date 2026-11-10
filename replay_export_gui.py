"""Small desktop front end for export_replay_day; run with python replay_export_gui.py."""
from datetime import date, datetime
from pathlib import Path
import os
import queue
import re
import threading
import tkinter as tk
from tkinter import filedialog, messagebox, scrolledtext, ttk

from export_replay_day import export_day, export_batch

ROOT = Path(__file__).resolve().parent


class ExportCancelled(Exception):
    pass


class ExportApp:
    def __init__(self, window):
        self.window = window
        window.title('行情回放包导出')
        window.geometry('860x640')
        self.messages = queue.Queue()
        self.cancel_event = threading.Event()
        self.running = False
        self.closing = False
        self.source = tk.StringVar(value=str(ROOT / 'market_archive' / 'ipc_sessions'))
        self.symbols = tk.StringVar(value='SOXL.BL')
        self.start = tk.StringVar(value=date.today().isoformat())
        self.end = tk.StringVar(value=date.today().isoformat())
        self.offset = tk.StringVar(value='+08:00')
        self.output = tk.StringVar()
        self.all_symbols = tk.BooleanVar()
        self.output_parent = Path('D:/replay_exports')
        self.suggested_output = ''
        for variable in (self.symbols, self.start, self.end, self.all_symbols):
            variable.trace_add('write', self.update_output)
        self.update_output()
        self.status = tk.StringVar(value='就绪')
        form = ttk.Frame(window, padding=12)
        form.pack(fill='x')
        form.columnconfigure(1, weight=1)
        self.controls = []
        for row, (label, variable) in enumerate([
            ('录制库 / 目录', self.source), ('股票（空格或逗号分隔）', self.symbols),
            ('开始日期 YYYY-MM-DD', self.start), ('结束日期（含当天）', self.end),
            ('接收日期时区', self.offset), ('输出目录（必须不存在）', self.output)]):
            ttk.Label(form, text=label).grid(row=row, column=0, sticky='w', pady=5)
            entry = ttk.Entry(form, textvariable=variable)
            entry.grid(row=row, column=1, sticky='ew', padx=8)
            self.controls.append(entry)
        for text, command, row, column in [
            ('选择目录', self.pick_source_dir, 0, 2),
            ('选择 SQLite', self.pick_source_file, 0, 3),
            ('选择位置', self.pick_output, 5, 2)]:
            button = ttk.Button(form, text=text, command=command)
            button.grid(row=row, column=column, padx=2)
            self.controls.append(button)
        check = ttk.Checkbutton(form, text='导出所选日期范围内全部股票（可能耗时较长）', variable=self.all_symbols)
        check.grid(row=6, column=1, sticky='w', pady=6)
        self.controls.append(check)
        ttk.Label(form, text='日期按接收时间筛选；+08:00 为北京时间。美东固定偏移可填 -04:00 / -05:00。').grid(row=7, column=0, columnspan=4, sticky='w')
        actions = ttk.Frame(window, padding=(12, 0))
        actions.pack(fill='x')
        self.go = ttk.Button(actions, text='开始导出', command=self.begin)
        self.go.pack(side='left')
        self.cancel = ttk.Button(actions, text='取消导出', command=self.request_cancel, state='disabled')
        self.cancel.pack(side='left', padx=8)
        ttk.Button(actions, text='打开输出位置', command=self.open_output).pack(side='left')
        ttk.Label(actions, textvariable=self.status).pack(side='right')
        self.bar = ttk.Progressbar(window, mode='indeterminate')
        self.bar.pack(fill='x', padx=12, pady=8)
        self.log = scrolledtext.ScrolledText(window, wrap='word', state='disabled')
        self.log.pack(fill='both', expand=True, padx=12, pady=(0, 12))
        window.protocol('WM_DELETE_WINDOW', self.close)
        window.after(100, self.poll)

    def pick_source_dir(self):
        path = filedialog.askdirectory(title='选择原始录制目录')
        if path:
            self.source.set(path)

    def pick_source_file(self):
        path = filedialog.askopenfilename(filetypes=[('SQLite 录制库', '*.sqlite3')])
        if path:
            self.source.set(path)

    def pick_output(self):
        path = filedialog.askdirectory(title='选择输出父目录；程序将在其下新建目录')
        if path:
            self.output_parent = Path(path)
            self.update_output(force=True)

    def update_output(self, *_args, force=False):
        # Preserve a manually edited output path when input fields change.
        if not force and self.output.get() != self.suggested_output:
            return
        symbols = list(dict.fromkeys(filter(None, re.split(r'[\s,，]+', self.symbols.get().strip().upper()))))
        label = 'ALL' if self.all_symbols.get() else ('_'.join(symbols) or 'SYMBOL')
        label = re.sub(r'[^A-Z0-9._-]', '_', label)
        first, last = self.start.get().strip(), self.end.get().strip()
        dates = first if first == last else f'{first}_{last}'
        dates = re.sub(r'[^0-9_-]', '_', dates)
        self.suggested_output = str(self.output_parent / f'export_{label}_{dates}')
        self.output.set(self.suggested_output)

    def open_output(self):
        path = Path(self.output.get()).resolve()
        if not path.is_dir():
            path = path.parent
        if path.is_dir():
            os.startfile(path)

    def begin(self):
        if self.running:
            return
        try:
            source = Path(self.source.get().strip())
            if not source.exists():
                raise ValueError('录制目录或 SQLite 文件不存在')
            first, last = self.start.get().strip(), self.end.get().strip()
            if datetime.strptime(first, '%Y-%m-%d') > datetime.strptime(last, '%Y-%m-%d'):
                raise ValueError('开始日期不能晚于结束日期')
            offset = self.offset.get().strip()
            if not re.fullmatch(r'[+-](?:0\d|1[0-4]):[0-5]\d', offset):
                raise ValueError('时区格式应为 +08:00 或 -04:00')
            symbols = list(dict.fromkeys(re.split(r'[\s,，]+', self.symbols.get().strip().upper())))
            all_symbols = self.all_symbols.get()
            if not all_symbols and any(not re.fullmatch(r'[A-Z0-9][A-Z0-9._+\-]*', s) for s in symbols):
                raise ValueError('请输入有效股票代码，例如 SOXL.BL CWENE.TR')
            if not self.output.get().strip():
                raise ValueError('请选择输出目录')
            output = Path(self.output.get().strip()).resolve()
            if output.exists():
                raise ValueError('输出目录已存在，请换一个新目录，避免覆盖')
        except ValueError as exc:
            messagebox.showerror('参数错误', str(exc))
            return
        self.running = True
        self.cancel_event.clear()
        self.status.set('正在导出')
        for control in self.controls:
            control.configure(state='disabled')
        self.go.configure(state='disabled')
        self.cancel.configure(state='normal')
        self.bar.start()
        threading.Thread(target=self.work, args=(source, output, symbols, first, last, offset, all_symbols), daemon=True).start()

    def work(self, source, output, symbols, first, last, offset, all_symbols):
        def progress(message):
            if self.cancel_event.is_set():
                raise ExportCancelled()
            self.messages.put(('log', message))
        try:
            sources = []
            for path in (source.rglob('*.sqlite3') if source.is_dir() else [source]):
                progress(f'发现录制库：{path.name}')
                sources.append(path)
            if not sources:
                raise ValueError('没有找到 .sqlite3 录制库')
            if not all_symbols and len(symbols) == 1 and first == last:
                result = export_day(sources, output, symbols[0], first, offset, progress=progress)
                summary = f"导出完成：{len(result['chunks'])} 个分块\n{output}"
            else:
                result = export_batch(sources, output, None if all_symbols else symbols, first, last, offset, progress=progress)
                summary = f"导出完成：{len(result['packages'])} 个回放包，{len(result['skipped'])} 项无有效数据\n{output}"
            self.messages.put(('done', summary))
        except Exception as exc:
            if self.cancel_event.is_set():
                self.messages.put(('done', '已取消，未发布的临时导出已清理'))
            else:
                self.messages.put(('error', f'{type(exc).__name__}: {exc}'))

    def request_cancel(self):
        self.cancel_event.set()
        self.status.set('正在取消，等待当前步骤退出…')
        self.cancel.configure(state='disabled')

    def poll(self):
        for _ in range(100):
            try:
                kind, message = self.messages.get_nowait()
            except queue.Empty:
                break
            self.log.configure(state='normal')
            self.log.insert('end', message + '\n')
            # Bound widget memory during long exports.
            if int(self.log.index('end-1c').split('.')[0]) > 2500:
                self.log.delete('1.0', '501.0')
            self.log.see('end')
            self.log.configure(state='disabled')
            if kind in ('done', 'error'):
                self.running = False
                self.bar.stop()
                self.status.set('失败' if kind == 'error' else message.split('\n')[0])
                for control in self.controls:
                    control.configure(state='normal')
                self.go.configure(state='normal')
                self.cancel.configure(state='disabled')
                if self.closing:
                    self.window.destroy()
                    return
                if kind == 'error':
                    messagebox.showerror('导出失败', message)
        self.window.after(100, self.poll)

    def close(self):
        if self.running:
            self.closing = True
            self.request_cancel()
        else:
            self.window.destroy()


if __name__ == '__main__':
    app_window = tk.Tk()
    ExportApp(app_window)
    app_window.mainloop()
