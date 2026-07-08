from dataclasses import dataclass, field
import threading
import time

@dataclass
class FeedTypeStats:
    """单个数据类型的 interval 统计"""
    received: int = 0          # UDP 接收报文数
    parsed: int = 0            # 解析成功数
    parse_failed: int = 0      # 解析失败数
    deduped: int = 0           # 去重丢弃数
    redis_written: int = 0     # Redis 写入成功数
    redis_failed: int = 0      # Redis 写入失败数
    last_received_at: float = 0.0   # 该类型最近接收时间
    last_parse_error_at: float = 0.0  # 该类型最近解析错误时间
    last_redis_error_at: float = 0.0  # 该类型最近 Redis 错误时间

@dataclass
class RuntimeStats:
    """运行时统计单例 — 仅 TOS / L1 / L2"""
    tos: FeedTypeStats = field(default_factory=FeedTypeStats)
    l1: FeedTypeStats = field(default_factory=FeedTypeStats)
    l2: FeedTypeStats = field(default_factory=FeedTypeStats)

    last_redis_write_at: float = 0.0   # 全局最近一次 Redis 成功写入时间
    last_flush_at: float = 0.0         # 最近一次 flush 执行时间
    hub_start_time: float = 0.0        # Hub 启动时间
    report_count: int = 0              # 已输出的 summary 次数
    flush_count: int = 0               # interval 内 flush 尝试次数
    flush_failed_count: int = 0        # interval 内 flush 失败次数

    _lock: threading.Lock = field(default_factory=threading.Lock, repr=False)

    def _get_feed_stats(self, feed_type: str) -> FeedTypeStats | None:
        if feed_type == 'tos':
            return self.tos
        elif feed_type == 'l1':
            return self.l1
        elif feed_type == 'l2':
            return self.l2
        return None

    def incr_received(self, feed_type: str):
        with self._lock:
            fs = self._get_feed_stats(feed_type)
            if fs:
                fs.received += 1
                fs.last_received_at = time.time()

    def incr_parsed(self, feed_type: str):
        with self._lock:
            fs = self._get_feed_stats(feed_type)
            if fs:
                fs.parsed += 1

    def incr_parse_failed(self, feed_type: str):
        with self._lock:
            fs = self._get_feed_stats(feed_type)
            if fs:
                fs.parse_failed += 1
                fs.last_parse_error_at = time.time()

    def incr_deduped(self, feed_type: str):
        with self._lock:
            fs = self._get_feed_stats(feed_type)
            if fs:
                fs.deduped += 1

    def incr_redis_written(self, feed_type: str, count: int = 1):
        with self._lock:
            fs = self._get_feed_stats(feed_type)
            if fs:
                fs.redis_written += count
            self.last_redis_write_at = time.time()

    def incr_redis_failed(self, feed_type: str, count: int = 1):
        with self._lock:
            fs = self._get_feed_stats(feed_type)
            if fs:
                fs.redis_failed += count
                fs.last_redis_error_at = time.time()

    def incr_flush(self):
        with self._lock:
            self.flush_count += 1
            self.last_flush_at = time.time()

    def incr_flush_failed(self):
        with self._lock:
            self.flush_failed_count += 1

    def snapshot(self) -> dict:
        with self._lock:
            snap = {
                'tos': FeedTypeStats(**self.tos.__dict__),
                'l1': FeedTypeStats(**self.l1.__dict__),
                'l2': FeedTypeStats(**self.l2.__dict__),
                'last_redis_write_at': self.last_redis_write_at,
                'last_flush_at': self.last_flush_at,
                'hub_start_time': self.hub_start_time,
                'report_count': self.report_count,
                'flush_count': self.flush_count,
                'flush_failed_count': self.flush_failed_count,
            }
            # 重置 interval 计数
            for fs in (self.tos, self.l1, self.l2):
                fs.received = 0
                fs.parsed = 0
                fs.parse_failed = 0
                fs.deduped = 0
                fs.redis_written = 0
                fs.redis_failed = 0
            self.flush_count = 0
            self.flush_failed_count = 0
            self.report_count += 1
            return snap
