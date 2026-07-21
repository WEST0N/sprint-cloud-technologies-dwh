import json
from typing import Optional, Dict

import redis


class RedisClient:
    def __init__(self, host: str, port: int, password: str, cert_path: str) -> None:
        self._client = redis.StrictRedis(
            host=host,
            port=port,
            password=password,
            ssl=True,
            ssl_ca_certs=cert_path)

    def set(self, k, v):
        self._client.set(k, json.dumps(v))

    def get(self, k) -> Optional[Dict]:
        obj = self._client.get(k)
        if not obj:
            return None
        return json.loads(obj)
