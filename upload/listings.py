"""Bounded, single-flight event snapshots; filesystem scans never run on aiohttp."""
import asyncio
import logging
import time
from collections import OrderedDict
from concurrent.futures import ThreadPoolExecutor

log = logging.getLogger('listings')


class EventListings:
    def __init__(self, loader, ttl=300, max_devices=128):
        self.loader = loader
        self.ttl = ttl
        self.max_devices = max_devices
        self.cache = OrderedDict()
        self.tasks = {}
        self.versions = {}
        # Limit concurrent scans independently of uploads and S3 downloads.
        self.executor = ThreadPoolExecutor(max_workers=2, thread_name_prefix='event-listings')

    async def get(self, imei):
        cached = self.cache.get(imei)
        if cached:
            self.cache.move_to_end(imei)
        if not cached or cached[0] == 0 or time.monotonic() - cached[0] >= self.ttl:
            if imei not in self.tasks:
                self.tasks[imei] = asyncio.create_task(self._refresh(imei))
            if not cached:
                return await asyncio.shield(self.tasks[imei])
        # Serve the last complete snapshot while its replacement is computed.
        return cached[1]

    def invalidate(self, imei):
        if imei in self.tasks:
            self.versions[imei] = self.versions.get(imei, 0) + 1
        cached = self.cache.get(imei)
        if cached:
            self.cache[imei] = (0, cached[1])

    async def _refresh(self, imei):
        version = self.versions.get(imei, 0)
        try:
            body = await asyncio.get_running_loop().run_in_executor(self.executor, self.loader, imei)
            updated = time.monotonic() if version == self.versions.get(imei, 0) else 0
            self.cache[imei] = (updated, body)
            self.cache.move_to_end(imei)
            while len(self.cache) > self.max_devices:
                self.cache.popitem(last=False)
            return body
        except Exception:
            log.exception('event listing refresh failed: %s', imei)
            cached = self.cache.get(imei)
            if cached:
                # Back off failed refreshes without discarding a usable snapshot.
                self.cache[imei] = (time.monotonic(), cached[1])
                return cached[1]
            raise
        finally:
            self.tasks.pop(imei, None)
            self.versions.pop(imei, None)

    async def close(self):
        await asyncio.gather(*list(self.tasks.values()), return_exceptions=True)
        self.executor.shutdown(wait=True)
