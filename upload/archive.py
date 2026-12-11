"""S3 archive and retrying disk backfill. Metadata stays local for event listings."""
import base64
import hashlib
import json
import logging
import mimetypes
import os
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError

log = logging.getLogger('archive')
LOCKS = [threading.RLock() for _ in range(256)]


def lock(path):
    return LOCKS[hash(str(path)) % len(LOCKS)]


class Archive:
    def __init__(self, root, bucket, client=None):
        self.root = Path(root)
        self.bucket = bucket
        self.client = client or boto3.client('s3', config=Config(
            signature_version='s3v4', connect_timeout=10, read_timeout=60, retries={'max_attempts': 3}))
        self.stop = threading.Event()
        self.cache = {}
        self.metadata_synced = {}
        self.cache_lock = threading.Lock()

    def key(self, path):
        return 'attachments/' + Path(path).relative_to(self.root).as_posix()

    def head(self, key):
        try:
            return self.client.head_object(Bucket=self.bucket, Key=key)
        except ClientError as exc:
            if exc.response['Error']['Code'] in ('404', 'NoSuchKey', 'NotFound'):
                return None
            raise

    def sync_file(self, path, force=False):
        with lock(path):
            if path.is_symlink() or not path.is_file():
                return
            before = path.stat()
            signature = (before.st_ino, before.st_size, before.st_mtime_ns)
            if path.name == ".meta.json" and self.metadata_synced.get(str(path)) == signature:
                return
            if not force and time.time() - before.st_mtime < 60:
                return
            key = self.key(path)
            digest = hashlib.md5()
            with path.open('rb') as stream:
                for chunk in iter(lambda: stream.read(1024 * 1024), b''):
                    digest.update(chunk)
                remote = self.head(key)
                if not remote or remote['ContentLength'] != before.st_size or remote['ETag'].strip('"') != digest.hexdigest():
                    stream.seek(0)
                    self.client.put_object(Bucket=self.bucket, Key=key, Body=stream,
                        ContentMD5=base64.b64encode(digest.digest()).decode(),
                        ContentType=mimetypes.guess_type(path.name)[0] or 'application/octet-stream')
                    remote = self.head(key)
            if not remote or remote['ContentLength'] != before.st_size or remote['ETag'].strip('"') != digest.hexdigest():
                raise RuntimeError('S3 verification failed: ' + key)
            after = path.stat()
            if (before.st_ino, before.st_size, before.st_mtime_ns) != (after.st_ino, after.st_size, after.st_mtime_ns):
                return
            with self.cache_lock:
                cached = self.cache.get(key.split('/')[1])
                if cached:
                    cached[1][key] = {'Key': key, 'Size': before.st_size}
            # Event metadata remains available locally and is also backed up.
            if path.name != '.meta.json':
                path.unlink()
                log.info('archived %s bytes=%d', key, before.st_size)
            else:
                self.metadata_synced[str(path)] = signature

    def safe_sync(self, path, force=False):
        try:
            self.sync_file(path, force=force)
        except Exception:
            log.exception('archive retry pending: %s', path)

    def run(self):
        with ThreadPoolExecutor(max_workers=4) as pool:
            while not self.stop.is_set():
                # executor.map is fed bounded batches to avoid queuing the entire volume.
                batch = []
                scanned = 0
                for folder, dirs, names in os.walk(self.root):
                    dirs[:] = [d for d in dirs if d != '_pending']
                    for name in names:
                        if self.stop.is_set():
                            return
                        if name.endswith('.part') or (name.startswith('.') and name != '.meta.json'):
                            continue
                        batch.append(Path(folder) / name)
                        scanned += 1
                        if len(batch) == 64:
                            list(pool.map(self.safe_sync, batch))
                            batch = []
                list(pool.map(self.safe_sync, batch))
                log.info('archive scan complete files_checked=%d', scanned)
                self.stop.wait(30)

    def objects(self, imei):
        with self.cache_lock:
            cached = self.cache.get(imei)
            if cached and time.monotonic() - cached[0] < 30:
                return list(cached[1].values())
        prefix = 'attachments/' + imei + '/'
        objects = {obj['Key']: obj for page in self.client.get_paginator('list_objects_v2').paginate(
            Bucket=self.bucket, Prefix=prefix) for obj in page.get('Contents', [])}
        with self.cache_lock:
            # Include files archived while this paginated listing was in flight.
            cached = self.cache.get(imei)
            if cached:
                objects.update(cached[1])
            self.cache[imei] = (time.monotonic(), objects)
        return list(objects.values())

    def url(self, path):
        key = self.key(path)
        if not self.head(key):
            return None
        return self.client.generate_presigned_url('get_object',
            Params={'Bucket': self.bucket, 'Key': key}, ExpiresIn=900)

    def restore_metadata(self):
        # Restore metadata on a replacement host, without replacing newer local data.
        for page in self.client.get_paginator('list_objects_v2').paginate(
                Bucket=self.bucket, Prefix='attachments/'):
            for obj in page.get('Contents', []):
                relative = obj['Key'][len('attachments/'):]
                parts = relative.split('/')
                if len(parts) != 3 or parts[-1] != '.meta.json' or any(p in ('', '.', '..') for p in parts):
                    continue
                path = self.root / relative
                with lock(path):
                    if path.exists():
                        continue
                    data = self.client.get_object(Bucket=self.bucket, Key=obj['Key'])['Body'].read()
                    json.loads(data)
                    path.parent.mkdir(parents=True, exist_ok=True)
                    path.write_bytes(data)
