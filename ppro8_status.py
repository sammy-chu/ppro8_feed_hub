"""
PPro8 状态检查工具
检查注册队列大小、已注册的 L1/L2 数量、端口订阅状态，并尝试用 GetSnapshot 拿数据

用法:
    python ppro8_status.py [SYMBOL]
    python ppro8_status.py NVDA.BL
    python ppro8_status.py --check-ports          # 只检查端口
    python ppro8_status.py --check-ports --udp-base 7000 --group-size 100
"""
import urllib.request, time, sys, socket, argparse, re

try:
    import redis as _redis
    HAS_REDIS = True
except ImportError:
    HAS_REDIS = False

# ── 参数 ──────────────────────────────────────────────────────────

parser = argparse.ArgumentParser(description='PPro8 状态检查工具')
parser.add_argument('symbol', nargs='?', default='NVDA.BL', help='测试用股票代码')
parser.add_argument('--host', type=str, default='127.0.0.1', help='PPro8 host')
parser.add_argument('--port', type=int, default=8080, help='PPro8 HTTP port')
parser.add_argument('--check-ports', action='store_true', help='检查 UDP 端口订阅状态')
parser.add_argument('--udp-base', type=int, default=7000, help='TOS UDP 基础端口')
parser.add_argument('--l2-offset', type=int, default=100, help='L2 端口相对 TOS 的偏移')
parser.add_argument('--group-size', type=int, default=100, help='每端口订阅股票数')
parser.add_argument('--port-scan-range', type=int, default=100,
                    help='从基础端口开始扫描多少个端口')
parser.add_argument('--redis-host', type=str, default='127.0.0.1')
parser.add_argument('--redis-port', type=int, default=6379)
parser.add_argument('--redis-password', type=str, default=None)
parser.add_argument('--key-prefix', type=str, default='ppro8')
_args = parser.parse_args()

HOST = _args.host
PORT = _args.port
SYM  = _args.symbol


def http(cmd, timeout=5):
    try:
        with urllib.request.urlopen(f'http://{HOST}:{PORT}/{cmd}', timeout=timeout) as r:
            return r.read().decode()
    except Exception as e:
        return f'ERROR: {e}'


# ── 端口检测 ──────────────────────────────────────────────────────

def check_udp_port(udp_port: int) -> dict:
    """检测单个 UDP 端口的状态。
    返回 {'port': int, 'bound': bool, 'holder': str}
      - bound=True  表示端口被占用（有进程在监听）
      - bound=False 表示端口空闲（可绑定）
    """
    result = {'port': udp_port, 'bound': False, 'holder': ''}
    try:
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        sock.bind(('', udp_port))
        sock.close()
        # 成功绑定再关闭 → 端口空闲
        result['bound'] = False
    except OSError as e:
        # 绑定失败 → 端口被占用
        result['bound'] = True
        result['holder'] = str(e)
    return result


def check_all_ports():
    """扫描 TOS 和 L2 的 UDP 端口范围，报告占用状态。"""
    tos_base = _args.udp_base
    l2_base  = _args.udp_base + _args.l2_offset
    scan_n   = _args.port_scan_range

    # 从 Redis 获取 hub 信息推算预期端口数
    expected_tos_ports = 0
    expected_l2_ports  = 0
    hub_alive = False
    symbol_count = 0

    if HAS_REDIS:
        try:
            r = _redis.Redis(host=_args.redis_host, port=_args.redis_port,
                             password=_args.redis_password, decode_responses=True,
                             socket_timeout=2)
            hb = r.get(f'{_args.key_prefix}:hub:heartbeat')
            if hb:
                age = time.time() - float(hb)
                hub_alive = age < 10
            syms = r.smembers(f'{_args.key_prefix}:hub:symbols')
            symbol_count = len(syms) if syms else 0
            if symbol_count > 0:
                import math
                expected_tos_ports = math.ceil(symbol_count / _args.group_size)
                expected_l2_ports  = math.ceil(symbol_count / _args.group_size)
        except Exception as e:
            print(f'  [Redis] 连接失败: {e}')

    print(f'\n{"=" * 60}')
    print(f'UDP 端口订阅状态检查')
    print(f'{"=" * 60}')

    if HAS_REDIS:
        status_str = '✓ 存活' if hub_alive else '✗ 无心跳/已离线'
        print(f'\n  Hub 状态: {status_str}')
        print(f'  订阅股票数: {symbol_count}')
        print(f'  预期 TOS 端口数: {expected_tos_ports}  (base={tos_base})')
        print(f'  预期 L2  端口数: {expected_l2_ports}  (base={l2_base})')

    # 扫描 TOS 端口
    print(f'\n  ┌── TOS 端口 ({tos_base} ~ {tos_base + scan_n - 1}) ──')
    tos_occupied = 0
    tos_free = 0
    for i in range(scan_n):
        p = tos_base + i
        res = check_udp_port(p)
        if res['bound']:
            tos_occupied += 1
            print(f'  │  {p}  ● 占用中 (被订阅)')
        else:
            tos_free += 1
    if tos_occupied == 0:
        print(f'  │  (全部空闲)')
    elif tos_free > 0:
        print(f'  │  (另有 {tos_free} 个端口空闲)')
    print(f'  └── 占用: {tos_occupied}/{scan_n}', end='')
    if expected_tos_ports > 0:
        if hub_alive:
            if tos_occupied == expected_tos_ports:
                print(f'  ✓ 符合预期')
            elif tos_occupied < expected_tos_ports:
                print(f'  ⚠ 少于预期({expected_tos_ports})，部分端口未启动')
            else:
                print(f'  ⚠ 多于预期({expected_tos_ports})，可能有残留进程')
        else:
            # Hub 离线
            if tos_occupied == 0:
                print(f'  ✓ 已全部释放')
            else:
                print(f'  ⚠ Hub 已离线但仍有端口被占用！')
    else:
        print()

    # 扫描 L2 端口
    print(f'\n  ┌── L2/L1 端口 ({l2_base} ~ {l2_base + scan_n - 1}) ──')
    l2_occupied = 0
    l2_free = 0
    for i in range(scan_n):
        p = l2_base + i
        res = check_udp_port(p)
        if res['bound']:
            l2_occupied += 1
            print(f'  │  {p}  ● 占用中 (被订阅)')
        else:
            l2_free += 1
    if l2_occupied == 0:
        print(f'  │  (全部空闲)')
    elif l2_free > 0:
        print(f'  │  (另有 {l2_free} 个端口空闲)')
    print(f'  └── 占用: {l2_occupied}/{scan_n}', end='')
    if expected_l2_ports > 0:
        if hub_alive:
            if l2_occupied == expected_l2_ports:
                print(f'  ✓ 符合预期')
            elif l2_occupied < expected_l2_ports:
                print(f'  ⚠ 少于预期({expected_l2_ports})，部分端口未启动')
            else:
                print(f'  ⚠ 多于预期({expected_l2_ports})，可能有残留进程')
        else:
            if l2_occupied == 0:
                print(f'  ✓ 已全部释放')
            else:
                print(f'  ⚠ Hub 已离线但仍有端口被占用！')
    else:
        print()

    # 总结
    print(f'\n  ── 总结 ──')
    total_occupied = tos_occupied + l2_occupied
    total_expected = expected_tos_ports + expected_l2_ports
    if not hub_alive and total_occupied > 0:
        print(f'  ⚠ Hub 已离线但仍有 {total_occupied} 个端口被占用！')
        print(f'    → 端口未被正确释放，可能需要终止残留进程或重启')
    elif hub_alive and total_occupied == total_expected:
        print(f'  ✓ Hub 在线，{total_occupied} 个端口全部正常占用')
    elif hub_alive and total_occupied < total_expected:
        print(f'  ⚠ Hub 在线但端口占用({total_occupied})少于预期({total_expected})')
    elif not hub_alive and total_occupied == 0:
        print(f'  ✓ Hub 离线，所有端口已释放')
    else:
        print(f'  端口占用: {total_occupied}  预期: {total_expected}')

    return tos_occupied, l2_occupied


# ── 主流程 ────────────────────────────────────────────────────────

if _args.check_ports:
    check_all_ports()
    sys.exit(0)

print('=' * 60)
print('PPro8 状态检查')
print('=' * 60)

# 1. 检查 L1 注册数量
print('\n[1] 已注册 L1 数量 (GetL1Registrations)...')
r = http('GetL1Registrations?')
count = r.count('Symbol=')
print(f'  已注册 L1: {count} 只')
print(f'  响应前200字符: {r[:200]}')

# 2. 用 GetSnapshot 直接拉 L2 快照（不走 SetOutput/UDP）
print(f'\n[2] GetSnapshot L2 for {SYM}...')
r = http(f'GetSnapshot?symbol={SYM}&feedtype=L2', timeout=10)
print(f'  响应: {r[:300]}')

# 3. 用 GetSnapshot 拉 L1 快照
print(f'\n[3] GetSnapshot L1 for {SYM}...')
r = http(f'GetSnapshot?symbol={SYM}&feedtype=L1', timeout=10)
print(f'  响应: {r[:300]}')

# 4. GetLv1 直接查价格
print(f'\n[4] GetLv1 for {SYM}...')
r = http(f'GetLv1?symbol={SYM}', timeout=10)
print(f'  响应: {r[:300]}')

# 5. 验证队列大小：做一次 Register 看返回的 QueueSize
print(f'\n[5] 当前队列大小（Register 一次看 RegistryQueueSize）...')
r = http(f'Register?symbol={SYM}&feedtype=L1')
m = re.search(r'PProApi="(\d+)"', r)
if m:
    q = int(m.group(1))
    print(f'  RegistryQueueSize = {q}')
    if q > 1000:
        print(f'  ⚠ 队列严重积压！正常应 < 500')
    elif q > 100:
        print(f'  ⚠ 队列偏高，PPro8 处理繁忙')
    else:
        print(f'  ✓ 队列正常')
else:
    print(f'  响应: {r[:200]}')

# 6. Deregister 清理
http(f'Deregister?symbol={SYM}&feedtype=L1')

# 7. 端口检查（始终运行）
check_all_ports()

print('\n完成')
