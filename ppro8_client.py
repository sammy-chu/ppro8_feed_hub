#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
PPro8 API 客户端

提供与PPro8 API交互的客户端类，封装了常用的API调用方法。
"""

import json
import logging
import queue
import socket
import threading
import time
from typing import Dict, List, Optional, Union, Any, Tuple, Callable
from urllib.parse import quote_plus, urlencode, quote

import requests
import callback_diagnostics as diagnostics
from ppro8_request_control import RequestDeferred

from ppro8_models import (
    ApiResponse, FeedType, Region, OutputStatus, OutputType,
    RegisterRequest, SetOutputRequest, GetSnapshotRequest, DeregisterRequest,
    ExecuteOrderRequest, OrderResponse, OrderStateResponse, OpenOrdersResponse,
    OpenPositionsResponse, TransactionsResponse, TraderInfoResponse,
    NewsDetailsResponse, ValidateSymbolResponse, BlotterResponse,
    L1RegistrationsResponse, ScriptStateResponse
)


class PPro8Client:
    """PPro8 API 客户端"""

    def __init__(self, host: str = "127.0.0.1", port: int = 8080, timeout: int = 5,
                 queue_max_size: int = 10000, base_path: str = ""):
        """初始化PPro8客户端

        Args:
            host: API主机地址，默认为127.0.0.1
            port: API端口，默认为8080
            timeout: 请求超时时间(秒)，默认为5秒
            queue_max_size: 队列最大长度，默认为10000
            base_path: API基础路径前缀，可选
        """
        self.host = host
        self.port = port
        self.timeout = timeout
        self._http_local = threading.local()
        self.request_control = None
        self.base_url = f"http://{host}:{port}"
        self.base_path = base_path.strip().strip("/")
        self.udp_listeners: Dict[int, Tuple[threading.Thread, threading.Event]] = {}
        self.output_format = "xml"  # 默认输出格式为XML
        
        # 队列相关属性
        self.queue_max_size = queue_max_size
        self.data_queues: Dict[int, queue.Queue] = {}  # 每个UDP端口对应一个队列
        self.queue_consumers: Dict[int, Tuple[threading.Thread, threading.Event]] = {}  # 队列消费者线程
        self.queue_stats: Dict[int, Dict[str, int]] = {}  # 队列统计信息
        
        # 配置日志
        self.logger = logging.getLogger(f"PPro8Client_{id(self)}")
        self.logger.propagate = False
        if not self.logger.handlers:
            handler = logging.StreamHandler()
            formatter = logging.Formatter('%(asctime)s - %(name)s - %(levelname)s - %(message)s')
            handler.setFormatter(formatter)
            self.logger.addHandler(handler)
            self.logger.setLevel(logging.INFO)

    def _build_url(self, path: str, base_path: Optional[str] = None) -> str:
        """构建完整的API URL

        Args:
            path: API路径

        Returns:
            完整的API URL
        """
        prefix = self.base_path if base_path is None else base_path.strip().strip("/")
        if prefix:
            return f"{self.base_url}/{prefix}/{path}"
        return f"{self.base_url}/{path}"

    def open_thread_http_session(self):
        """Give this worker its own persistent HTTP connection pool.

        The worker owner must close the returned Session after its requests end.
        Other threads continue using their existing HTTP behavior.
        """
        session = requests.Session()
        self._http_local.session = session
        return session

    def _http_get(self, path: str, probe: bool = False) -> ApiResponse:
        """发送HTTP GET请求
        
        Args:
            path: API路径
            
        Returns:
            API响应对象
        """
        url = self._build_url(path)
        max_retries = 1 if probe else 3
        last_error = None
        session = getattr(self._http_local, 'session', None)
        http_get = session.get if session is not None else requests.get

        def send(target, retry):
            if self.request_control is None:
                return http_get(target, timeout=self.timeout)
            return self.request_control.call(http_get, target, self.timeout,
                retry=retry or getattr(self._http_local, 'subscription_retry', False), probe=probe)
        
        for attempt in range(max_retries):
            try:
                resp = send(url, attempt > 0)
                if resp.status_code == 404 and "Invalid path:" in resp.text and not self.base_path and not probe:
                    for alt_base in ("pproapi", "PProApi"):
                        alt_url = self._build_url(path, base_path=alt_base)
                        try:
                            alt_resp = send(alt_url, True)
                            if alt_resp.status_code == 200:
                                self.base_path = alt_base
                                return ApiResponse(
                                    status_code=alt_resp.status_code,
                                    content=alt_resp.text,
                                    success=True,
                                    error_message=None
                                )
                        except RequestDeferred:
                            raise
                        except Exception:
                            continue
                            
                return ApiResponse(
                    status_code=resp.status_code,
                    content=resp.text,
                    success=resp.status_code == 200,
                    error_message=None if resp.status_code == 200 else resp.text
                )
            except RequestDeferred as e:
                return ApiResponse(status_code=0, content=None, success=False, error_message=str(e))
            except Exception as e:
                last_error = e
                if attempt < max_retries - 1:
                    delay = 0.5 * (attempt + 1)
                    if self.request_control is not None:
                        if self.request_control.stop.wait(delay):
                            break
                    else:
                        time.sleep(delay)
                else:
                    self.logger.error(f"HTTP GET failed for {url}: {e}")
        
        return ApiResponse(
            status_code=0,
            content=None,
            success=False,
            error_message=str(last_error)
        )

    def set_json_output(self) -> ApiResponse:
        """设置API输出格式为JSON"""
        self.output_format = "json"
        return self._http_get("SetJSonOn?")

    def set_xml_output(self) -> ApiResponse:
        """设置API输出格式为XML"""
        self.output_format = "xml"
        return self._http_get("SetXMLOn?")

    def register_feed(self, request: RegisterRequest) -> ApiResponse:
        """注册数据订阅

        Args:
            request: 注册请求对象

        Returns:
            API响应对象
        """
        params = {
            "feedtype": request.feedtype.value
        }
        if request.symbol:
            params["symbol"] = request.symbol
        if request.region is not None:
            params["region"] = request.region.value

        path = f"Register?{urlencode(params)}"
        return self._http_get(path)

    def set_output(self, request: SetOutputRequest) -> ApiResponse:
        """设置数据输出

        Args:
            request: 设置输出请求对象

        Returns:
            API响应对象
        """
        # 处理输出目标，可以是UDP端口或输出类型
        output_value = request.output
        if isinstance(output_value, OutputType):
            output_value = output_value.value

        params = {
            "feedtype": request.feedtype.value,
            "output": output_value,
            "status": request.status.value
        }
        if request.symbol:
            params["symbol"] = request.symbol
        if request.region is not None:
            params["region"] = request.region.value

        path = f"SetOutput?{urlencode(params)}"
        return self._http_get(path)

    def get_snapshot(self, request: GetSnapshotRequest) -> ApiResponse:
        """获取数据快照

        Args:
            request: 获取快照请求对象

        Returns:
            API响应对象
        """
        params = {
            "feedtype": request.feedtype.value
        }
        if request.symbol:
            params["symbol"] = request.symbol
        if request.region is not None:
            params["region"] = request.region.value

        path = f"GetSnapshot?{urlencode(params)}"
        return self._http_get(path)

    def deregister_feed(self, request: DeregisterRequest) -> ApiResponse:
        """取消数据订阅

        Args:
            request: 取消订阅请求对象

        Returns:
            API响应对象
        """
        params = {
            "symbol": request.symbol,
            "feedtype": request.feedtype.value
        }
        if request.region is not None:
            params["region"] = request.region.value

        path = f"Deregister?{urlencode(params)}"
        return self._http_get(path)

    def execute_order(self, request: ExecuteOrderRequest) -> OrderResponse:
        """执行订单

        Args:
            request: 执行订单请求对象

        Returns:
            订单响应对象
        """
        # 对 ordername 做百分号编码（空格为 %20），避免默认 urlencode 将空格编码为 '+'
        encoded_ordername = quote(request.order_name, safe="")

        params = {
            "symbol": request.symbol,
            "shares": request.shares
        }
        if request.limit_price is not None:
            params["limitprice"] = request.limit_price

        # 添加可选参数
        optional_params = {
            "priceadjust": request.price_adjust,
            "stopprice": request.stop_price,
            "displaysize": request.display_size,
            "minexecsize": request.min_exec_size,
            "pegdifference": request.peg_difference
        }

        for key, value in optional_params.items():
            if value is not None:
                params[key] = value

        path = f"ExecuteOrder?ordername={encoded_ordername}&{urlencode(params)}"
        response = self._http_get(path)

        # 解析订单编号
        order_number = None
        if response.success and response.content:
            # 根据输出格式解析订单编号
            # 这里需要根据实际返回格式调整解析逻辑
            pass

        return OrderResponse(
            status_code=response.status_code,
            content=response.content,
            success=response.success,
            error_message=response.error_message,
            order_number=order_number
        )

    def get_order_state(self, order_number: str) -> OrderStateResponse:
        """获取订单状态

        Args:
            order_number: 订单编号

        Returns:
            订单状态响应对象
        """
        path = f"GetOrderState?ordernumber={quote_plus(order_number)}"
        response = self._http_get(path)

        # 解析订单状态
        state = None
        if response.success and response.content:
            # 根据输出格式解析订单状态
            # 这里需要根据实际返回格式调整解析逻辑
            pass

        return OrderStateResponse(
            status_code=response.status_code,
            content=response.content,
            success=response.success,
            error_message=response.error_message,
            state=state
        )

    # 新增：根据 requestId 映射订单号
    def get_order_number(self, request_id: str) -> ApiResponse:
        """通过请求编号(requestId)获取订单号(orderNumber)"""
        path = f"GetOrderNumber?requestid={quote_plus(request_id)}"
        return self._http_get(path)

    def get_open_orders(self, user: str) -> OpenOrdersResponse:
        """获取未结订单

        Args:
            user: 用户ID

        Returns:
            未结订单响应对象
        """
        path = f"GetOpenOrders?user={quote_plus(user)}"
        response = self._http_get(path)

        # 解析未结订单列表
        orders = []
        if response.success and response.content:
            # 根据输出格式解析未结订单列表
            # 这里需要根据实际返回格式调整解析逻辑
            pass

        return OpenOrdersResponse(
            status_code=response.status_code,
            content=response.content,
            success=response.success,
            error_message=response.error_message,
            orders=orders
        )

    def get_l1_registrations(self) -> L1RegistrationsResponse:
        """获取当前L1订阅

        Returns:
            L1订阅响应对象
        """
        path = "GetL1Registrations?"
        response = self._http_get(path)

        # 解析已注册的交易品种列表
        registrations = []
        if response.success and response.content:
            # 根据输出格式解析已注册的交易品种列表
            # 这里需要根据实际返回格式调整解析逻辑
            pass

        return L1RegistrationsResponse(
            status_code=response.status_code,
            content=response.content,
            success=response.success,
            error_message=response.error_message,
            registrations=registrations
        )

    def get_summary_export(self, tool: str, key: str) -> ApiResponse:
        """导出 Summary 工具数据到本地 CSV 文件 (Get 指令)

        Args:
            tool: Summary 工具实例名，例如 'Summary_1'
            key: 数据层级键值，例如 'NCSA Equity^GODOT^F.NY' (可右键 Copy Key to Clipboard 获取)

        Returns:
            API响应对象 (注意: 数据不会在响应中返回，而是写入 PPro8 本地日志文件)
        """
        params = {
            "type": "tool",
            "tool": tool,
            "key": key
        }
        path = f"Get?{urlencode(params)}"
        return self._http_get(path)

    def start_udp_listener(self, udp_port: int, callback: Callable[[str], None], output_file: Optional[str] = None) -> bool:
        """启动UDP监听器

        Args:
            udp_port: UDP端口
            callback: 数据回调函数
            output_file: 输出文件路径，可选

        Returns:
            是否成功启动
        """
        if udp_port in self.udp_listeners:
            return False

        # 尝试绑定端口，确保端口可用
        sock = None
        try:
            sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
            sock.bind(("", udp_port))
            sock.settimeout(1.0)
            # 增大接收缓冲区
            try:
                sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4 * 1024 * 1024)
            except Exception:
                pass
        except Exception as e:
            if sock is not None:
                sock.close()
            self.logger.error(f"Failed to bind UDP port {udp_port}: {e}")
            return False

        # 初始化队列和统计信息
        self.data_queues[udp_port] = queue.Queue(maxsize=self.queue_max_size)
        self.queue_stats[udp_port] = {
            'received': 0,
            'processed': 0,
            'dropped': 0,
            'queue_full_count': 0,
            'encoding_errors': 0
        }

        # 启动UDP监听线程
        stop_event = threading.Event()
        thread = threading.Thread(
            target=self._udp_listener_thread,
            args=(sock, udp_port, stop_event, output_file)
        )
        thread.daemon = True
        thread.start()
        self.udp_listeners[udp_port] = (thread, stop_event)

        # 启动队列消费者线程
        consumer_stop_event = threading.Event()
        consumer_thread = threading.Thread(
            target=self._queue_consumer_thread,
            args=(udp_port, consumer_stop_event, callback)
        )
        consumer_thread.daemon = True
        consumer_thread.start()
        self.queue_consumers[udp_port] = (consumer_thread, consumer_stop_event)

        self.logger.info(f"Started UDP listener and queue consumer for port {udp_port}")
        return True

    def stop_udp_listener(self, udp_port: int) -> bool:
        """停止UDP监听器

        Args:
            udp_port: UDP端口

        Returns:
            是否成功停止
        """
        if udp_port not in self.udp_listeners:
            return False

        # 停止UDP监听线程
        thread, stop_event = self.udp_listeners[udp_port]
        stop_event.set()
        thread.join(timeout=2.0)
        del self.udp_listeners[udp_port]

        # 停止队列消费者线程
        if udp_port in self.queue_consumers:
            consumer_thread, consumer_stop_event = self.queue_consumers[udp_port]
            consumer_stop_event.set()
            consumer_thread.join(timeout=2.0)
            del self.queue_consumers[udp_port]

        # 清理队列和统计信息
        if udp_port in self.data_queues:
            del self.data_queues[udp_port]
        if udp_port in self.queue_stats:
            del self.queue_stats[udp_port]

        self.logger.info(f"Stopped UDP listener and queue consumer for port {udp_port}")
        return True

    def _udp_listener_thread(self, sock: socket.socket, udp_port: int, stop_event: threading.Event,
                            output_file: Optional[str] = None) -> None:
        """UDP监听线程

        Args:
            sock: 已绑定的socket对象
            udp_port: UDP端口
            stop_event: 停止事件
            output_file: 输出文件路径，可选
        """
        # sock 已在 start_udp_listener 中创建并绑定

        file_handle = None
        if output_file:
            file_handle = open(output_file, "a", encoding="utf-8")

        data_queue = self.data_queues[udp_port]
        stats = self.queue_stats[udp_port]
        last_pressure_warning = float("-inf")
        last_drop_warning = float("-inf")

        try:
            while not stop_event.is_set():
                try:
                    data, _ = sock.recvfrom(65535)
                    
                    # 尝试UTF-8解码，如果失败则尝试latin-1或忽略错误
                    try:
                        text = data.decode('utf-8')
                    except UnicodeDecodeError:
                        try:
                            text = data.decode('latin-1')
                        except UnicodeDecodeError:
                             text = data.decode('utf-8', errors='ignore')
                        # stats['encoding_errors'] += 1
                        # self.logger.warning(f"UDP数据UTF-8解码失败 (端口 {udp_port}), 使用备用编码/忽略错误. 原始数据长度: {len(data)} bytes")
                    
                    stats['received'] += 1
                    
                    if stats['received'] == 1:
                        self.logger.info(f"First packet received on port {udp_port}, length: {len(data)} bytes. Content preview: {text[:100]}")

                    # 将数据入队
                    try:
                        data_queue.put_nowait(text)
                    except queue.Full:
                        stats['dropped'] += 1
                        stats['queue_full_count'] += 1
                        now = time.monotonic()
                        if now - last_drop_warning >= 5:
                            self.logger.warning(f"Queue full for port {udp_port}; dropped total={stats['dropped']}, queue={data_queue.qsize()}")
                            last_drop_warning = now
                    
                    # 写入文件
                    if file_handle:
                        file_handle.write(text + "\n")
                        file_handle.flush()
                        
                    # 队列长度监控
                    queue_size = data_queue.qsize()
                    if queue_size > self.queue_max_size * 0.8 and time.monotonic() - last_pressure_warning >= 5:
                        last_pressure_warning = time.monotonic()
                        self.logger.warning(f"Queue for port {udp_port} is {queue_size}/{self.queue_max_size} ({queue_size/self.queue_max_size*100:.1f}% full)")
                        
                except socket.timeout:
                    continue
        finally:
            if file_handle:
                file_handle.close()
            sock.close()

    def _queue_consumer_thread(self, udp_port: int, stop_event: threading.Event,
                              callback: Callable[[str], None]) -> None:
        """队列消费者线程

        Args:
            udp_port: UDP端口
            stop_event: 停止事件
            callback: 数据回调函数
        """
        data_queue = self.data_queues[udp_port]
        stats = self.queue_stats[udp_port]

        while not stop_event.is_set():
            try:
                # 从队列中获取数据，设置超时避免阻塞
                text = data_queue.get(timeout=1.0)
                
                started = diagnostics.begin(udp_port)
                failed = False
                try:
                    # 调用回调函数处理数据
                    callback(text)
                    stats['processed'] += 1
                except Exception as e:
                    failed = True
                    self.logger.error(f"Error in callback for port {udp_port}: {e}")
                finally:
                    diagnostics.finish(stats, started, failed)
                    data_queue.task_done()
                    
            except queue.Empty:
                continue
            except Exception as e:
                self.logger.error(f"Error in queue consumer for port {udp_port}: {e}")

    def get_queue_stats(self, udp_port: int) -> Optional[Dict[str, int]]:
        """获取队列统计信息

        Args:
            udp_port: UDP端口

        Returns:
            队列统计信息字典，如果端口不存在则返回None
        """
        if udp_port not in self.queue_stats:
            return None
            
        stats = self.queue_stats[udp_port].copy()
        if udp_port in self.data_queues:
            stats['queue_size'] = self.data_queues[udp_port].qsize()
        return stats

    def get_all_queue_stats(self) -> Dict[int, Dict[str, int]]:
        """获取所有队列的统计信息

        Returns:
            所有队列的统计信息字典
        """
        all_stats = {}
        for udp_port in list(self.queue_stats):
            all_stats[udp_port] = self.get_queue_stats(udp_port)
        return all_stats

    def close(self) -> None:
        """关闭客户端，停止所有UDP监听器"""
        for udp_port in list(self.udp_listeners.keys()):
            self.stop_udp_listener(udp_port)
