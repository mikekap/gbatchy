from gbatchy import batch_context, pget, spawn
from gbatchy.clients.memcached import BatchMemcachedClient
from gbatchy.clients.redis import BatchRedisClient


class MemoryCache:
    def __init__(self):
        self.data = {}
        self.get_calls = 0

    def get_multi(self, keys):
        self.get_calls += 1
        return {k: self.data[k] for k in keys if k in self.data}

    def set_multi(self, values, time=0):
        self.data.update(values)
        return []


def test_memcached_batches_gets_and_preserves_missing_values():
    backend = MemoryCache()
    backend.data.update(a=1, b=2)
    client = BatchMemcachedClient(backend)

    @batch_context
    def run():
        return pget(spawn(client.get, key) for key in ('a', 'b', 'missing'))

    assert run() == [1, 2, None]
    assert backend.get_calls == 1


def test_redis_pipeline_groups_results():
    class Pipeline:
        def __init__(self):
            self.calls = []
        def __enter__(self):
            return self
        def __exit__(self, *args):
            pass
        def get(self, key):
            self.calls.append(key)
        def execute(self, **kwargs):
            return list(self.calls)

    class Redis:
        def __init__(self):
            self.pipelines = []
        def pipeline(self, **kwargs):
            pipeline = Pipeline()
            self.pipelines.append(pipeline)
            return pipeline

    backend = Redis()
    client = BatchRedisClient(backend)

    def fetch(*keys):
        with client.pipeline() as pipeline:
            for key in keys:
                pipeline.get(key)
            return pipeline.execute()

    @batch_context
    def run():
        return pget([spawn(fetch, 'a', 'b'), spawn(fetch, 'c')])

    assert run() == [['a', 'b'], ['c']]
    assert len(backend.pipelines) == 1
