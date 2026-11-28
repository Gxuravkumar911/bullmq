"""
Tests for connecting through Redis Sentinel.

The unit tests only build clients and never open a socket. The end-to-end test
needs a running sentinel and is skipped unless BULLMQ_TEST_SENTINEL is set to
"host:port" of a sentinel monitoring a master group named by
BULLMQ_TEST_SENTINEL_NAME (default "mymaster").
"""

import asyncio
import os
import unittest
from uuid import uuid4

from redis.asyncio.sentinel import SentinelConnectionPool

from bullmq import Queue, Worker
from bullmq.redis_connection import RedisConnection


def sentinel_hosts(conn: RedisConnection):
    return [
        (s.connection_pool.connection_kwargs["host"], s.connection_pool.connection_kwargs["port"])
        for s in conn._sentinel.sentinels
    ]


class TestSentinelConnectionOptions(unittest.IsolatedAsyncioTestCase):
    async def test_builds_master_client_from_ioredis_style_options(self):
        conn = RedisConnection({
            "sentinels": [{"host": "sentinel-a", "port": 26380}, {"host": "sentinel-b"}],
            "name": "mymaster",
            "password": "master-secret",
            "db": 2,
        }, skipVersionCheck=True)
        try:
            pool = conn.conn.connection_pool
            self.assertIsInstance(pool, SentinelConnectionPool)
            self.assertEqual(pool.service_name, "mymaster")
            self.assertEqual(pool.connection_kwargs["password"], "master-secret")
            self.assertEqual(pool.connection_kwargs["db"], 2)
            self.assertTrue(pool.connection_kwargs["decode_responses"])
            self.assertEqual(sentinel_hosts(conn), [("sentinel-a", 26380), ("sentinel-b", 26379)])
        finally:
            await conn.close()

    async def test_accepts_tuple_addresses(self):
        conn = RedisConnection({"sentinels": [("10.0.0.1", "26379")], "name": "mymaster"})
        try:
            self.assertEqual(sentinel_hosts(conn), [("10.0.0.1", 26379)])
        finally:
            await conn.close()

    async def test_sentinel_credentials_and_socket_options_apply_to_sentinels(self):
        conn = RedisConnection({
            "sentinels": [{"host": "sentinel-a", "port": 26379}],
            "name": "mymaster",
            "password": "master-secret",
            "sentinelUsername": "sentinel-user",
            "sentinelPassword": "sentinel-secret",
            "socket_connect_timeout": 3,
        })
        try:
            sentinel_kwargs = conn._sentinel.sentinels[0].connection_pool.connection_kwargs
            self.assertEqual(sentinel_kwargs["username"], "sentinel-user")
            self.assertEqual(sentinel_kwargs["password"], "sentinel-secret")
            self.assertEqual(sentinel_kwargs["socket_connect_timeout"], 3)

            master_kwargs = conn.conn.connection_pool.connection_kwargs
            self.assertEqual(master_kwargs["password"], "master-secret")
            self.assertNotIn("sentinelPassword", master_kwargs)
            self.assertNotIn("sentinelUsername", master_kwargs)
        finally:
            await conn.close()

    async def test_host_and_port_are_ignored_in_sentinel_mode(self):
        conn = RedisConnection({
            "sentinels": [{"host": "sentinel-a", "port": 26379}],
            "name": "mymaster",
            "host": "should-not-be-used",
            "port": 1234,
        })
        try:
            master_kwargs = conn.conn.connection_pool.connection_kwargs
            self.assertNotIn("host", master_kwargs)
            self.assertNotIn("port", master_kwargs)
        finally:
            await conn.close()

    async def test_blocking_connection_gets_its_own_client_with_longer_socket_timeout(self):
        opts = {"sentinels": [{"host": "sentinel-a", "port": 26379}], "name": "mymaster"}
        conn = RedisConnection(opts)
        blocking = RedisConnection(opts, blockingTimeout=10)
        try:
            self.assertIsNot(conn.conn, blocking.conn)
            self.assertGreater(blocking.conn.connection_pool.connection_kwargs["socket_timeout"], 10)
        finally:
            await conn.close()
            await blocking.close()

    def test_requires_master_name(self):
        with self.assertRaisesRegex(ValueError, '"name"'):
            RedisConnection({"sentinels": [{"host": "sentinel-a", "port": 26379}]})

    def test_requires_at_least_one_sentinel(self):
        with self.assertRaisesRegex(ValueError, '"sentinels"'):
            RedisConnection({"sentinels": [], "name": "mymaster"})


@unittest.skipUnless(os.environ.get("BULLMQ_TEST_SENTINEL"), "BULLMQ_TEST_SENTINEL is not set")
class TestSentinelEndToEnd(unittest.IsolatedAsyncioTestCase):
    async def test_worker_processes_job_through_sentinel(self):
        host, port = os.environ["BULLMQ_TEST_SENTINEL"].rsplit(":", 1)
        connection = {
            "sentinels": [{"host": host, "port": int(port)}],
            "name": os.environ.get("BULLMQ_TEST_SENTINEL_NAME", "mymaster"),
        }
        queue_name = f"__test_sentinel__{uuid4().hex}"
        queue = Queue(queue_name, {"connection": connection})
        processed = asyncio.get_running_loop().create_future()

        async def process(job, token):
            processed.set_result(job.data)
            return "done"

        worker = Worker(queue_name, process, {"connection": connection})
        try:
            await queue.add("test", {"via": "sentinel"})
            self.assertEqual(await asyncio.wait_for(processed, 10), {"via": "sentinel"})
        finally:
            await worker.close()
            await queue.obliterate()
            await queue.close()


if __name__ == "__main__":
    unittest.main()
