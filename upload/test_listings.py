import asyncio
import threading
import unittest
from listings import EventListings


class EventListingsTest(unittest.IsolatedAsyncioTestCase):
    async def test_stale_snapshot_is_served_while_one_refresh_runs(self):
        started = threading.Event()
        release = threading.Event()
        calls = []
        def loader(imei):
            calls.append(imei)
            if len(calls) > 1:
                started.set()
                release.wait(5)
            return str(len(calls))
        cache = EventListings(loader)
        try:
            self.assertEqual('1', await cache.get('123'))
            cache.invalidate('123')
            self.assertEqual('1', await cache.get('123'))
            self.assertTrue(await asyncio.to_thread(started.wait, 2))
            self.assertEqual('1', await cache.get('123'))
            self.assertEqual(2, len(calls))
            release.set()
            await asyncio.gather(*list(cache.tasks.values()))
            self.assertEqual('2', await cache.get('123'))
        finally:
            release.set()
            await cache.close()

    async def test_refresh_failure_retains_the_previous_snapshot(self):
        def loader(imei):
            raise OSError('disk unavailable')
        cache = EventListings(loader)
        cache.cache['123'] = (0, '{"events": [{"identifier": "old"}]}')
        try:
            with self.assertLogs('listings', level='ERROR'):
                body = await cache.get('123')
                await asyncio.gather(*list(cache.tasks.values()))
            self.assertIn('old', body)
            self.assertEqual(body, await cache.get('123'))
        finally:
            await cache.close()

    async def test_upload_during_refresh_keeps_result_marked_for_refresh(self):
        started = threading.Event()
        release = threading.Event()
        def loader(imei):
            started.set()
            release.wait(5)
            return '{"events": []}'
        cache = EventListings(loader)
        pending = asyncio.create_task(cache.get('123'))
        try:
            self.assertTrue(await asyncio.to_thread(started.wait, 2))
            cache.invalidate('123')
            release.set()
            await pending
            self.assertEqual(0, cache.cache['123'][0])
        finally:
            release.set()
            await cache.close()


if __name__ == '__main__':
    unittest.main()
