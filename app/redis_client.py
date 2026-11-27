"""One place to build Redis clients, with every timeout set explicitly.

Found under load: redis-py 8 gives each connection a 5-second socket timeout
by default, even though the pool's settings show None. Any XREAD BLOCK longer
than that raises TimeoutError instead of returning empty, so a job that sat
in the queue for more than 5s killed its client's SSE stream. Never rely on
the defaults here.
"""

from __future__ import annotations

from redis.asyncio import BlockingConnectionPool, Redis

SOCKET_TIMEOUT_S = 30.0


def make_redis(url: str, max_connections: int = 1000) -> Redis:
    # Each open SSE stream holds one connection while it waits in XREAD BLOCK.
    # A *blocking* pool makes extra requests wait for a free connection
    # instead of failing straight away when the pool is full.
    pool = BlockingConnectionPool.from_url(
        url,
        max_connections=max_connections,
        timeout=10,  # max wait for a free connection from the pool
        socket_timeout=SOCKET_TIMEOUT_S,
        socket_connect_timeout=5,
        health_check_interval=30,
    )
    return Redis(connection_pool=pool)
