#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
PPro8 API 模型定义

基于PPro8 API文档创建的数据模型，用于处理PPro8 API的请求和响应数据。
"""

from dataclasses import dataclass, field
from enum import Enum, auto
from typing import List, Dict, Optional, Union, Any
from datetime import datetime


# 枚举类型定义
class FeedType(str, Enum):
    """数据订阅类型"""
    L1 = "L1"  # Level 1行情
    TOS = "TOS"  # Time and Sales (成交记录)
    L2 = "L2"  # Level 2行情
    IMBALANCE = "IMBALANCE"  # 交易不平衡数据
    OSTAT = "OSTAT"  # 订单状态
    ORDEREVENT = "ORDEREVENT"  # 订单事件
    PAPIORDER = "PAPIORDER"  # PAPI订单
    NEWS = "NEWS"  # 新闻
    SCRIPTS = "SCRIPTS"  # 脚本


class Region(int, Enum):
    """区域代码"""
    NCSA = 1  # 北美
    EMEA = 2  # 欧洲、中东和非洲
    APAC = 3  # 亚太
    AUNZ = 4  # 澳大利亚和新西兰


class OrderStatus(int, Enum):
    """订单状态码"""
    # 具体状态码含义需要根据GetOrderState接口文档补充
    STATUS_0 = 0
    STATUS_1 = 1
    STATUS_2 = 2
    STATUS_3 = 3
    STATUS_4 = 4
    STATUS_5 = 5
    STATUS_6 = 6
    STATUS_7 = 7
    STATUS_8 = 8
    STATUS_9 = 9
    STATUS_10 = 10


class OutputType(str, Enum):
    """数据输出类型"""
    UDP = "port"  # 通过UDP端口输出
    BY_KEY = "bykey"  # 按键输出到文件
    BY_TYPE = "bytype"  # 按类型输出到文件


class OutputStatus(str, Enum):
    """输出状态"""
    ON = "on"  # 开启
    OFF = "off"  # 关闭


# 基础数据模型
@dataclass
class Symbol:
    """交易品种符号"""
    code: str  # 代码，如 "0700.HK"
    region: Optional[Region] = None  # 区域，可选
    
    def __str__(self) -> str:
        return self.code


@dataclass
class L1Data:
    """Level 1行情数据"""
    symbol: str  # 交易品种
    bid: float  # 买价
    ask: float  # 卖价
    bid_size: int  # 买量
    ask_size: int  # 卖量
    last: float  # 最新成交价
    volume: int  # 成交量
    timestamp: datetime  # 时间戳


@dataclass
class L2Data:
    """Level 2 行情数据"""
    symbol: str  # 交易品种
    mmid: str  # 做市商ID
    side: str  # 方向 (bid/ask)
    price: float  # 价格
    volume: int  # 数量
    depth: int  # 深度
    sequence_number: int  # 序列号
    timestamp: datetime  # 时间戳


@dataclass
class L1Entry:
    """L1数据解析后的条目"""
    local_time: str  # 本地时间
    message: str  # 消息类型
    market_time: str  # 市场时间
    symbol: str  # 交易品种
    bid: float  # 买价
    ask: float  # 卖价
    bid_size: int  # 买量
    ask_size: int  # 卖量
    last: float  # 最新成交价
    volume: int  # 成交量
    tick: str  # 价格变动方向


@dataclass
class L2Entry:
    """L2数据解析后的条目"""
    local_time: str  # 本地时间
    message: str  # 消息类型
    market_time: str  # 市场时间
    symbol: str  # 交易品种
    mmid: str  # 做市商ID
    side: str  # 方向 (B=bid, A=ask)
    price: float  # 价格
    volume: int  # 数量
    depth: int  # 深度
    sequence_number: int  # 序列号


@dataclass
class TOSData:
    """Time and Sales数据(成交记录)"""
    symbol: str  # 交易品种
    price: float  # 成交价
    size: int  # 成交量
    condition: str  # 成交条件
    tick: str  # 价格变动方向
    mmid: str  # 做市商ID
    timestamp: datetime  # 时间戳


@dataclass
class ImbalanceData:
    """交易不平衡数据"""
    symbol: str  # 交易品种
    side: str  # 方向
    volume: int  # 数量
    auction_price: float  # 拍卖价格
    timestamp: datetime  # 时间戳


@dataclass
class Order:
    """订单信息"""
    symbol: str  # 交易品种
    order_number: Optional[str] = None  # 订单编号
    limit_price: Optional[float] = None  # 限价
    order_name: Optional[str] = None  # 订单模板名称
    shares: Optional[int] = None  # 数量
    price_adjust: Optional[float] = None  # 价格调整
    stop_price: Optional[float] = None  # 止损价
    display_size: Optional[int] = None  # 显示数量
    min_exec_size: Optional[int] = None  # 最小执行数量
    peg_difference: Optional[float] = None  # 挂单价差
    side: Optional[str] = None  # 方向(bid/offer)
    status: Optional[OrderStatus] = None  # 订单状态


@dataclass
class BasketOrder:
    """篮子订单"""
    basket_name: str  # 篮子名称
    orders: List[Order] = field(default_factory=list)  # 订单列表


@dataclass
class ListOrder:
    """列表订单"""
    symbol: str  # 交易品种
    order_list_name: str  # 订单列表名称
    shares: int  # 数量


@dataclass
class TraderInfo:
    """交易员信息"""
    trader: str  # 交易员ID
    region: Region  # 区域
    asset_id: str  # 资产ID
    # 其他字段根据GetTraderInfo接口返回补充


@dataclass
class Script:
    """脚本信息"""
    script_id: str  # 脚本ID
    status: Optional[str] = None  # 脚本状态


@dataclass
class NewsItem:
    """新闻项"""
    alert_id: str  # 新闻ID
    title: Optional[str] = None  # 标题
    content: Optional[str] = None  # 内容
    timestamp: Optional[datetime] = None  # 时间戳


# API请求模型
@dataclass
class RegisterRequest:
    """注册数据订阅请求"""
    symbol: Optional[str]  # 交易品种
    feedtype: FeedType  # 数据类型
    region: Optional[Region] = None  # 区域，可选


@dataclass
class SetOutputRequest:
    """设置数据输出请求"""
    symbol: Optional[str]  # 交易品种
    feedtype: FeedType  # 数据类型
    output: Union[int, OutputType]  # 输出目标(UDP端口或输出类型)
    status: OutputStatus  # 状态(on/off)
    region: Optional[Region] = None  # 区域，可选


@dataclass
class GetSnapshotRequest:
    """获取快照请求"""
    symbol: str  # 交易品种
    feedtype: FeedType  # 数据类型
    region: Optional[Region] = None  # 区域，可选


@dataclass
class DeregisterRequest:
    """取消数据订阅请求"""
    symbol: Optional[str]  # 交易品种
    feedtype: FeedType  # 数据类型
    region: Optional[Region] = None  # 区域，可选


@dataclass
class ExecuteOrderRequest:
    """执行订单请求"""
    symbol: str  # 交易品种
    limit_price: float  # 限价
    order_name: str  # 订单模板名称
    shares: int  # 数量
    price_adjust: Optional[float] = None  # 价格调整
    stop_price: Optional[float] = None  # 止损价
    display_size: Optional[int] = None  # 显示数量
    min_exec_size: Optional[int] = None  # 最小执行数量
    peg_difference: Optional[float] = None  # 挂单价差


@dataclass
class ExecuteBasketOrderRequest:
    """执行篮子订单请求"""
    basket_name: str  # 篮子名称


@dataclass
class ExecuteListOrderRequest:
    """执行列表订单请求"""
    symbol: str  # 交易品种
    order_list_name: str  # 订单列表名称
    shares: int  # 数量


@dataclass
class CancelOrderRequest:
    """取消订单请求"""
    type: str  # 取消类型(all/ordernumber等)
    symbol: Optional[str] = None  # 交易品种，可选
    side: Optional[str] = None  # 方向(bid/offer)，可选
    order_number: Optional[str] = None  # 订单编号，可选


@dataclass
class OrderCancelReplaceRequest:
    """订单取消替换请求(改单)"""
    order_number: str  # 订单编号
    shares: int  # 新数量(仅可减量)


@dataclass
class CancelScriptRequest:
    """取消脚本请求"""
    script_id: str  # 脚本ID


@dataclass
class CancelAllScriptsRequest:
    """取消所有脚本请求"""
    user: str  # 用户ID
    region: Region  # 区域
    asset_id: str  # 资产ID


@dataclass
class GetOrderStateRequest:
    """获取订单状态请求"""
    order_number: str  # 订单编号


@dataclass
class GetOpenOrdersRequest:
    """获取未结订单请求"""
    user: str  # 用户ID


@dataclass
class GetOpenPositionsRequest:
    """获取持仓请求"""
    user: str  # 用户ID


@dataclass
class GetTraderInfoRequest:
    """获取交易员信息请求"""
    trader: str  # 交易员ID
    region: Region  # 区域
    asset_id: str  # 资产ID


@dataclass
class GetTransactionsRequest:
    """获取成交历史请求"""
    user: str  # 用户ID


@dataclass
class GetNewsDetailsRequest:
    """获取新闻详情请求"""
    alert_id: str  # 新闻ID


@dataclass
class ValidateSymbolRequest:
    """校验交易品种请求"""
    symbol: str  # 交易品种
    time: Optional[int] = None  # 时间，可选


@dataclass
class GetBlotterRequest:
    """获取交易流水请求"""
    user: str  # 用户ID


# API响应模型
@dataclass
class ApiResponse:
    """API通用响应"""
    status_code: int  # HTTP状态码
    content: Any  # 响应内容
    success: bool = True  # 是否成功
    error_message: Optional[str] = None  # 错误信息


@dataclass
class OrderResponse(ApiResponse):
    """订单响应"""
    order_number: Optional[str] = None  # 订单编号


@dataclass
class OrderStateResponse(ApiResponse):
    """订单状态响应"""
    state: Optional[OrderStatus] = None  # 订单状态


@dataclass
class OpenOrdersResponse(ApiResponse):
    """未结订单响应"""
    orders: List[Order] = field(default_factory=list)  # 订单列表


@dataclass
class Position:
    """持仓信息"""
    symbol: str  # 交易品种
    quantity: int  # 数量
    average_price: float  # 平均价格
    unrealized_pnl: Optional[float] = None  # 未实现盈亏


@dataclass
class OpenPositionsResponse(ApiResponse):
    """持仓响应"""
    positions: List[Position] = field(default_factory=list)  # 持仓列表


@dataclass
class Transaction:
    """成交记录"""
    order_number: str  # 订单编号
    symbol: str  # 交易品种
    quantity: int  # 数量
    price: float  # 价格
    timestamp: datetime  # 时间戳
    side: str  # 方向(buy/sell)


@dataclass
class TransactionsResponse(ApiResponse):
    """成交历史响应"""
    transactions: List[Transaction] = field(default_factory=list)  # 成交记录列表


@dataclass
class TraderInfoResponse(ApiResponse):
    """交易员信息响应"""
    trader_info: Optional[TraderInfo] = None  # 交易员信息


@dataclass
class NewsDetailsResponse(ApiResponse):
    """新闻详情响应"""
    news_item: Optional[NewsItem] = None  # 新闻项


@dataclass
class ValidateSymbolResponse(ApiResponse):
    """校验交易品种响应"""
    valid: bool = False  # 是否有效
    details: Optional[Dict[str, Any]] = None  # 详细信息


@dataclass
class BlotterItem:
    """交易流水项"""
    timestamp: datetime  # 时间戳
    action: str  # 操作类型
    symbol: str  # 交易品种
    quantity: int  # 数量
    price: float  # 价格
    order_number: Optional[str] = None  # 订单编号


@dataclass
class BlotterResponse(ApiResponse):
    """交易流水响应"""
    items: List[BlotterItem] = field(default_factory=list)  # 流水项列表


@dataclass
class L1RegistrationsResponse(ApiResponse):
    """L1订阅响应"""
    registrations: List[str] = field(default_factory=list)  # 已注册的交易品种列表


@dataclass
class ScriptStateResponse(ApiResponse):
    """脚本状态响应"""
    script: Optional[Script] = None  # 脚本信息
