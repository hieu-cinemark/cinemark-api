"""Redis giả cho các test xử lý hàng đợi Omar."""


class OmarQueueRedis:
    """Redis giả cho omar_comments: hash, giá trị, set và pipeline sadd."""

    def __init__(self):
        self.hashes = {}
        self.values = {}
        self.sets = {}

    async def hkeys(self, key):
        return [name.encode() for name in self.hashes.get(key, {})]

    async def hset(self, key, field=None, value=None, mapping=None):
        self.hashes.setdefault(key, {})
        if mapping:
            self.hashes[key].update(mapping)
        else:
            self.hashes[key][field] = value

    async def hgetall(self, key):
        return dict(self.hashes.get(key, {}))

    async def hlen(self, key):
        return len(self.hashes.get(key, {}))

    async def hdel(self, key, field):
        self.hashes.get(key, {}).pop(field, None)

    async def hget(self, key, field):
        return self.hashes.get(key, {}).get(field)

    async def delete(self, key):
        self.values.pop(key, None)
        self.hashes.pop(key, None)

    async def get(self, key):
        return self.values.get(key)

    async def set(self, key, value, **kwargs):
        self.values[key] = value
        return True

    async def srem(self, key, member):
        self.sets.setdefault(key, set()).discard(member)

    def pipeline(self):
        redis = self

        class Pipe:
            def __init__(self):
                self.members = []

            def sadd(self, key, member):
                self.members.append((key, member))

            async def execute(self):
                results = []
                for key, member in self.members:
                    seen = redis.sets.setdefault(key, set())
                    results.append(0 if member in seen else 1)
                    seen.add(member)
                return results

        return Pipe()
