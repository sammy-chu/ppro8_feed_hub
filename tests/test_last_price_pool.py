"""Exercise pool sizing without running writer startup or touching the DB."""
import ast
from pathlib import Path
from types import SimpleNamespace
import unittest
from unittest.mock import MagicMock

import redis


class LastPricePoolTests(unittest.TestCase):
    def functions(self, pool, chunk_size=200):
        source = Path(__file__).resolve().parents[1] / 'ppro8_last_price_writer.py'
        module = ast.parse(source.read_text(encoding='utf-8'))
        names = {'redis_pool_capacity', 'configure_redis_pool'}
        nodes = [n for n in module.body if isinstance(n, ast.FunctionDef) and n.name in names]
        ns = dict(_pool=pool, args=SimpleNamespace(chunk_size=chunk_size), logger=MagicMock())
        exec(compile(ast.Module(body=nodes, type_ignores=[]), '<pool setup>', 'exec'), ns)
        return ns

    def test_full_universe_has_room_for_all_blocking_readers_and_flush(self):
        pool = redis.ConnectionPool(max_connections=64)
        ns = self.functions(pool)
        ns['configure_redis_pool'](list(range(17286)))
        self.assertEqual(pool.max_connections, 95)
        # make_connection allocates connection objects without opening sockets.
        connections = [pool.make_connection() for _ in range(87+8)]
        self.assertEqual(len(connections), 95)
        with self.assertRaises(redis.exceptions.ConnectionError):
            pool.make_connection()

    def test_capacity_tracks_chunk_size_and_keeps_small_pool_floor(self):
        capacity = self.functions(None)['redis_pool_capacity']
        self.assertEqual(capacity(200, 200), 64)
        self.assertEqual(capacity(17286, 100), 181)
        self.assertEqual(capacity(17286, 1000), 64)
        with self.assertRaises(ValueError):
            capacity(10, 0)


if __name__ == '__main__':
    unittest.main()
