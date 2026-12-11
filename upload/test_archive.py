import asyncio
import threading
import hashlib
import json
import os
import tempfile
import time
import unittest
from pathlib import Path
from unittest.mock import patch

from aiohttp import FormData
from aiohttp.test_utils import TestClient, TestServer
from botocore.exceptions import ClientError
import main
from archive import Archive


class FakeS3:
    def __init__(self):
        self.data = {}
        self.fail_put = False
        self.bad_verify = False
        self.prefixes = []

    def head_object(self, Bucket, Key):
        if Key not in self.data:
            raise ClientError({'Error': {'Code': '404'}}, 'HeadObject')
        data = self.data[Key]
        return {'ContentLength': len(data), 'ETag': '"' + (
            'bad' if self.bad_verify else hashlib.md5(data).hexdigest()) + '"'}

    def put_object(self, Bucket, Key, Body, ContentMD5, ContentType):
        if self.fail_put:
            raise OSError('S3 unavailable')
        self.data[Key] = Body.read()

    def get_paginator(self, operation):
        return self

    def paginate(self, Bucket, Prefix):
        self.prefixes.append(Prefix)
        # Multiple pages exercise pagination and hidden metadata handling.
        for key, data in self.data.items():
            if key.startswith(Prefix):
                yield {'Contents': [{'Key': key, 'Size': len(data)}]}

    def generate_presigned_url(self, *args, **kwargs):
        return 'https://example.com/signed'


class ArchiveTest(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.s3 = FakeS3()
        self.archive = Archive(self.root, 'test', self.s3)
        self.path = self.root / '123' / 'abc' / 'clip.mp4'
        self.path.parent.mkdir(parents=True)
        self.path.write_bytes(b'video')
        os.utime(self.path, (time.time() - 120,) * 2)

    def test_verified_upload_removes_local_and_updates_listing_cache(self):
        self.archive.objects('123')
        self.archive.sync_file(self.path)
        self.assertFalse(self.path.exists())
        self.assertEqual(b'video', self.s3.data['attachments/123/abc/clip.mp4'])
        self.assertEqual(1, len(self.archive.objects('123')))

    def test_failure_retains_local_for_retry(self):
        self.s3.fail_put = True
        with self.assertRaises(OSError):
            self.archive.sync_file(self.path)
        self.assertTrue(self.path.exists())
        self.s3.fail_put = False
        self.archive.sync_file(self.path)
        self.assertFalse(self.path.exists())

    def test_bad_checksum_retains_local(self):
        self.s3.bad_verify = True
        with self.assertRaises(RuntimeError):
            self.archive.sync_file(self.path)
        self.assertTrue(self.path.exists())

    def test_metadata_is_backed_up_but_retained(self):
        meta = self.path.with_name('.meta.json')
        meta.write_text('{"type":"fatigue"}')
        self.archive.sync_file(meta, force=True)
        self.assertTrue(meta.exists())
        self.assertIn('attachments/123/abc/.meta.json', self.s3.data)

    def test_recent_files_are_left_for_active_uploads(self):
        os.utime(self.path, None)
        self.archive.sync_file(self.path)
        self.assertTrue(self.path.exists())
        self.assertFalse(self.s3.data)

    def test_existing_identical_s3_copy_needs_no_upload(self):
        self.s3.data[self.archive.key(self.path)] = b'video'
        self.s3.fail_put = True
        self.archive.sync_file(self.path)
        self.assertFalse(self.path.exists())

    def test_event_prefix_does_not_list_whole_camera_and_stays_current(self):
        self.assertEqual([], self.archive.objects('123', 'abc'))
        self.assertEqual(['attachments/123/abc/'], self.s3.prefixes)
        self.archive.sync_file(self.path)
        objects = self.archive.objects('123', 'abc')
        self.assertEqual(['attachments/123/abc/clip.mp4'], [o['Key'] for o in objects])



class RoutesTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        self.s3 = FakeS3()
        self.archive = Archive(self.root, 'test', self.s3)
        self.patches = [patch.object(main, 'STORE_DIR', self.root),
                        patch.object(main, 'ARCHIVE', self.archive),
                        patch.dict(os.environ, {'ATTACHMENTS_S3_BUCKET': ''})]
        for p in self.patches:
            p.start()
        self.client = TestClient(TestServer(main.build_app()))
        await self.client.start_server()

    async def asyncTearDown(self):
        await self.client.close()
        for p in reversed(self.patches):
            p.stop()
        self.temp.cleanup()

    async def test_archived_only_files_remain_listed_and_downloadable(self):
        self.s3.data['attachments/123/abc/clip.mp4'] = b'video'
        self.s3.data['attachments/123/abc/.meta.json'] = b'{}'
        response = await self.client.get('/attachments/123/abc')
        files = (await response.json())['files']
        self.assertEqual(['clip.mp4'], [f['name'] for f in files])
        response = await self.client.get('/attachments/123')
        events = (await response.json())['events']
        self.assertEqual(1, events[0]['fileCount'])
        self.assertTrue(events[0]['hasVideo'])
        response = await self.client.get('/attachments/123/abc/clip.mp4', allow_redirects=False)
        self.assertEqual(302, response.status)
        self.assertEqual('https://example.com/signed', response.headers['Location'])

    async def test_single_event_only_queries_its_s3_prefix(self):
        response = await self.client.get('/attachments/123/abc')
        self.assertEqual(200, response.status)
        self.assertEqual(['attachments/123/abc/'], self.s3.prefixes)

    async def test_blocked_scan_does_not_block_health_or_other_file_listings(self):
        started = threading.Event()
        release = threading.Event()
        calls = []
        def slow_scan(imei):
            calls.append(imei)
            started.set()
            release.wait(5)
            return '{"events": []}'
        self.client.server.app[main.EVENT_LISTINGS].loader = slow_scan
        pending = [asyncio.create_task(self.client.get('/attachments/123')) for _ in range(3)]
        try:
            self.assertTrue(await asyncio.to_thread(started.wait, 2))
            health = await asyncio.wait_for(self.client.get('/health'), 1)
            self.assertEqual(200, health.status)
            listing = await asyncio.wait_for(self.client.get('/attachments/123/abc'), 1)
            self.assertEqual(200, listing.status)
            self.assertEqual(['123'], calls)
        finally:
            release.set()
            await asyncio.gather(*pending)

    async def test_raw_upload_is_archived_before_success(self):
        response = await self.client.post('/upload?filename=123456789012_abcdef12_1_00.jpg', data=b'image',
                                          headers={'Content-Type': 'image/jpeg'})
        self.assertEqual(200, response.status)
        self.assertEqual(b'image', self.s3.data['attachments/123456789012/abcdef12/123456789012_abcdef12_1_00.jpg'])
        self.assertFalse((self.root / '123456789012/abcdef12/123456789012_abcdef12_1_00.jpg').exists())

    async def test_multipart_upload_archives_media_and_callback_metadata(self):
        data = FormData()
        data.add_field('file', b'image', filename='camera.jpg', content_type='image/jpeg')
        data.add_field('filename', '123456789012_abcdef12_1_00.jpg')
        data.add_field('callbackBody', json.dumps({'lat': '1.5', 'lng': '2.5'}))
        response = await self.client.post('/upload', data=data)
        self.assertEqual(200, response.status)
        meta = json.loads(self.s3.data['attachments/123456789012/abcdef12/.meta.json'])
        self.assertEqual(1.5, meta['lat'])
        self.assertTrue((self.root / '123456789012/abcdef12/.meta.json').exists())

    async def test_local_and_archived_files_deduplicate_and_keep_metadata(self):
        folder = self.root / '123/abc'
        folder.mkdir(parents=True)
        (folder / 'clip.mp4').write_bytes(b'video')
        (folder / '.meta.json').write_text(json.dumps({'type': 'fatigue', 'time': 100}))
        self.s3.data['attachments/123/abc/clip.mp4'] = b'video'
        response = await self.client.get('/attachments/123')
        event = (await response.json())['events'][0]
        self.assertEqual(1, event['fileCount'])
        self.assertEqual('fatigue', event['type'])


if __name__ == '__main__':
    unittest.main()
