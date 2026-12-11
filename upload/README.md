# Attachment storage

Set `ATTACHMENTS_S3_BUCKET` and AWS credentials to enable automatic archiving.
Compose uses the existing `FTP_S3_BUCKET` and AWS credentials. Keys remain
`attachments/<imei>/<identifier>/<filename>` so the API's existing S3 links work.

New uploads are archived immediately. Four background workers backfill existing
files and retry failures. The backfill ignores recently modified files (60 seconds),
`.part` files and `_pending`; it repeats after each complete scan. S3 failures leave
local files intact. Each completed media file is removed only after S3 HEAD confirms
both its byte count and the MD5 ETag; uploads also send Content-MD5. Event `.meta.json`
files are backed up and kept locally. File listings merge local files and S3 objects;
archived downloads redirect to a 15-minute signed URL. Event listings retain metadata
and count archived files. On startup, missing metadata is restored from S3.

The initial backfill may take hours. Watch `docker logs media-upload` for `archived`,
`archive retry pending`, and `archive scan complete`, and use `df -h` to monitor disk.
Incomplete `_pending` and `.part` files are deliberately not deleted by the archive.

Run tests with `python -m unittest discover -s upload -v` after installing
`upload/requirements.txt`. Tests cover S3 failures, checksum failures, retry, existing
copies, metadata retention, API listings, signed redirects and both upload formats.
