"""
Event-attachment sink for Jimi JT/T 808 dashcams.

Traccar answers an ADAS/DMS alarm (0x64/0x65) with
`VIDEOUPLOAD,<host>,<port>,<alarmLabel>,<channel>,<type>#`; the camera then
`POST /upload`s the event clip (.mp4) and snapshots (.jpg) as multipart:
  file       the binary (its own filename is just <channel>_<epoch>)
  filename   <imei>_<alarmLabel(32 hex)>_<channel>_<seq>.<ext>   <- the real key
  timestamp  epoch ms
  sign       md5(filename + timestamp + "jimidvr@123!443") hex, base64-wrapped
Reply must be Jimi dvr-upload's exact body
  {"code": 200, "message": "File upload success", "data": <filename>}
or the camera reports UPLOADFILEFAIL and re-POSTs every ~5 min.

Files are stored under STORE_DIR/<imei>/<alarmLabel>/<filename> and served
back over HTTP so the frontend can list and play an event's media.
"""
import asyncio
import threading
import hashlib
import json
import logging
import os
import re
import time
from pathlib import Path
from uuid import uuid4

from aiohttp import web
from archive import Archive, lock
from listings import EventListings

logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"), format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("upload")

PORT = int(os.getenv("UPLOAD_PORT", "10005"))
STORE_DIR = Path(os.getenv("STORE_DIR", "/data/attachments"))
ARCHIVE = None
MAX_BYTES = int(os.getenv("MAX_UPLOAD_BYTES", str(256 * 1024 * 1024)))
ALLOWED_EXT = {".mp4", ".h264", ".jpg", ".jpeg", ".png"}
# Jimi dvr-upload contract: sign = md5(filename + timestamp + SECRET), lowercase
# hex. The camera then base64-wraps that hex string. Reject bad signs only when
# STRICT_SIGN is set - otherwise just log.
SIGN_SECRET = os.getenv("SIGN_SECRET", "jimidvr@123!443")
STRICT_SIGN = os.getenv("STRICT_SIGN", "") not in ("", "0", "false")

# Some firmware families (the 8654078… cameras, and anything else sharing that
# ODM lineage) add a `callbackBody` JSON field to every upload carrying where
# and when the alarm happened. It used to be read and dropped. These are the
# event-level keys worth keeping: they are the only source of an event position
# we have, since this Traccar instance cannot return historical alarm positions
# (see handle_events). Whitelisted rather than merged wholesale so a camera
# field can never collide with Traccar's own type/alarm/level/time/kind.
CALLBACK_EVENT_FIELDS = (
    "lat", "lng", "alarmTime", "camera", "eventType", "videoBegin", "videoEnd")
# Form fields are truncated for logging; callbackBody needs room to stay
# parseable as JSON.
FIELD_LIMIT = 256
CALLBACK_FIELD_LIMIT = 4096

SAFE_NAME = re.compile(r"[^A-Za-z0-9._-]")
# The camera's `filename` form field: <imei>_<alarmLabel(32 hex)>_<channel>_<seq>.<ext>
FILENAME_FIELD = re.compile(r"^(\d{10,17})_([0-9A-Fa-f]{8,64})_")


def sanitize(name: str) -> str:
    return SAFE_NAME.sub("_", os.path.basename(name or "")).lstrip(".")


async def _write(path: Path, chunks) -> int:
    path.parent.mkdir(parents=True, exist_ok=True)
    written = 0
    tmp = path.with_suffix(path.suffix + ".part")
    with tmp.open("wb") as handle:
        async for chunk in chunks:
            written += len(chunk)
            if written > MAX_BYTES:
                handle.close()
                tmp.unlink(missing_ok=True)
                raise web.HTTPRequestEntityTooLarge(max_size=MAX_BYTES, actual_size=written)
            handle.write(chunk)
    await asyncio.to_thread(_finish_upload, tmp, path)
    return written


def _finish_upload(source, destination):
    with lock(destination):
        source.replace(destination)


async def _iter_part(part, size=64 * 1024):
    while True:
        chunk = await part.read_chunk(size)
        if not chunk:
            return
        yield chunk


async def _iter_body(request, size=64 * 1024):
    while True:
        chunk = await request.content.read(size)
        if not chunk:
            return
        yield chunk


def _dest(stored_name):
    """<imei>/<alarmLabel>/<name> from the camera's `filename` field, else _unsorted/."""
    match = FILENAME_FIELD.match(stored_name)
    if match:
        return STORE_DIR / match.group(1) / match.group(2).lower() / stored_name
    return STORE_DIR / "_unsorted" / stored_name


def _merge_meta(folder: Path, data: dict, overwrite: bool) -> dict:
    with lock(folder / ".meta.json"):
        return _merge_meta_locked(folder, data, overwrite)


def _merge_meta_locked(folder: Path, data: dict, overwrite: bool) -> dict:
    """Fold `data` into folder/.meta.json instead of replacing it.

    An event's metadata arrives from two independent sources in no
    guaranteed order -- Traccar's POST /event (which decodes the alarm
    type) and the camera's own callbackBody (which carries the position).
    A plain write_text() from either one silently erased the other's half.
    `overwrite` marks Traccar as authoritative for the keys it sends,
    while the camera's per-file values are first-writer-wins so the
    earliest file in an event sets the position.
    """
    path = folder / ".meta.json"
    meta = {}
    if path.is_file():
        try:
            meta = json.loads(path.read_text())
        except Exception:
            log.warning("unreadable .meta.json at %s, rewriting", folder)
    for key, value in data.items():
        if value is None:
            continue
        if overwrite or key not in meta:
            meta[key] = value
    folder.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(".json.part")
    temporary.write_text(json.dumps(meta))
    temporary.replace(path)
    return meta


def _callback_event_meta(raw: str) -> dict:
    """The event-level fields out of the camera's `callbackBody` JSON."""
    try:
        body = json.loads(raw)
    except Exception:
        log.warning("unparseable callbackBody: %.120r", raw)
        return {}
    if not isinstance(body, dict):
        return {}
    meta = {}
    for key in CALLBACK_EVENT_FIELDS:
        value = body.get(key)
        if value is None:
            continue
        if key in ("lat", "lng"):
            try:
                value = float(value)
            except (TypeError, ValueError):
                pass
        meta[key] = value
    return meta


def _ok(filename):
    # dvr-upload's exact success body - anything else and the camera reports
    # UPLOADFILEFAIL and re-POSTs every ~5 min.
    return web.json_response({"code": 200, "message": "File upload success", "data": filename})


def _fail(message, status=400):
    return web.json_response({"code": status, "message": message}, status=status)


def _sign_ok(filename, timestamp, sign):
    if not sign:
        return False
    want = hashlib.md5((filename + timestamp + SIGN_SECRET).encode("utf-8")).hexdigest()
    got = sign.strip().lower()
    if len(got) != 32:  # camera also sends base64(hex)
        try:
            import base64
            got = base64.b64decode(sign).decode().strip().lower()
        except Exception:
            pass
    return got == want


async def handle_upload(request: web.Request) -> web.Response:
    log.info(
        "POST %s query=%s ct=%r len=%s ua=%r",
        request.path, dict(request.query), request.content_type,
        request.headers.get("Content-Length"), request.headers.get("User-Agent"))

    if not (request.content_type or "").startswith("multipart/"):
        return await _handle_raw(request)

    reader = await request.multipart()
    pending = None
    suffix = ".bin"
    fields = {}
    async for part in reader:
        if part.name == "file" and part.filename:
            suffix = Path(sanitize(part.filename)).suffix.lower() or ".bin"
            pending = STORE_DIR / "_pending" / (uuid4().hex + suffix)
            await _write(pending, _iter_part(part))
        else:
            limit = CALLBACK_FIELD_LIMIT if part.name == "callbackBody" else FIELD_LIMIT
            fields[part.name] = (await part.text())[:limit]
    # callbackBody is kept in full for _callback_event_meta but shortened
    # here: these logs are already the noisiest thing on the box.
    log.info("  fields=%s pending=%s", {
        key: (value[:120] + "…" if len(value) > 120 else value)
        for key, value in fields.items()}, bool(pending))

    if pending is None or not pending.exists():
        return _fail("The file content is empty", 400)

    name_field = fields.get("filename", "")
    if not name_field:
        pending.unlink(missing_ok=True)
        return _fail("The filename cannot be empty", 400)
    if not _sign_ok(name_field, fields.get("timestamp", ""), fields.get("sign", "")):
        log.warning("sign mismatch for %s (ts=%s)", name_field, fields.get("timestamp"))
        if STRICT_SIGN:
            pending.unlink(missing_ok=True)
            return _fail("Signature error", 400)

    # The `filename` field is <imei>_<alarmLabel>_<channel>_<seq>.<ext>.
    stored = sanitize(name_field)
    if Path(stored).suffix.lower() not in ALLOWED_EXT:
        pending.unlink(missing_ok=True)
        return _fail("extension not allowed", 400)
    dest = _dest(stored)
    dest.parent.mkdir(parents=True, exist_ok=True)
    await asyncio.to_thread(_finish_upload, pending, dest)
    log.info("stored %s (%d bytes)", dest.relative_to(STORE_DIR).as_posix(), dest.stat().st_size)
    if fields.get("callbackBody"):
        meta = _callback_event_meta(fields["callbackBody"])
        if meta:
            await asyncio.to_thread(_merge_meta, dest.parent, meta, False)
            if ARCHIVE:
                await asyncio.to_thread(ARCHIVE.safe_sync, dest.parent / ".meta.json", True)
    if ARCHIVE:
        await asyncio.to_thread(ARCHIVE.safe_sync, dest, True)
    request.app[EVENT_LISTINGS].invalidate(dest.relative_to(STORE_DIR).parts[0])
    return _ok(name_field)


async def _handle_raw(request: web.Request) -> web.Response:
    disp = request.headers.get("Content-Disposition", "")
    match = re.search(r'filename="?([^"]+)"?', disp)
    name = sanitize((match.group(1) if match else request.query.get("filename"))
                    or f"{int(time.time() * 1000)}.bin")
    if Path(name).suffix.lower() not in ALLOWED_EXT:
        return _fail("extension not allowed", 400)
    dest = _dest(name)
    dest.parent.mkdir(parents=True, exist_ok=True)
    size = await _write(dest, _iter_body(request))
    log.info("stored %s (%d bytes)", dest.relative_to(STORE_DIR), size)
    if ARCHIVE:
        await asyncio.to_thread(ARCHIVE.safe_sync, dest, True)
    request.app[EVENT_LISTINGS].invalidate(dest.relative_to(STORE_DIR).parts[0])
    return _ok(name)


async def handle_list(request: web.Request) -> web.Response:
    imei = sanitize(request.match_info["imei"])
    label = sanitize(request.match_info["label"]).lower()
    return web.json_response(await asyncio.to_thread(_list_files, imei, label))


def _list_files(imei, label):
    directory = STORE_DIR / imei / label
    archived = ARCHIVE.objects(imei, label) if ARCHIVE else []
    files = []
    for entry in (sorted(directory.iterdir()) if directory.is_dir() else []):
        if entry.name.startswith(".") or entry.name.endswith(".part"):
            continue
        try:
            size = entry.stat().st_size
        except FileNotFoundError:
            continue
        files.append({"name": entry.name, "bytes": size,
                      "url": f"/attachments/{imei}/{label}/{entry.name}"})
    merged = {f["name"]: f for f in files}
    prefix = f"attachments/{imei}/{label}/"
    for obj in archived:
        if not obj["Key"].startswith(prefix):
            continue
        name = obj["Key"][len(prefix):]
        if not name or "/" in name or name.startswith(".") or name.endswith(".part"):
            continue
        merged.setdefault(name, {"name": name, "bytes": obj["Size"],
                                 "url": f"/attachments/{imei}/{label}/{name}"})
    return {"files": sorted(merged.values(), key=lambda f: f["name"])}


async def handle_file(request: web.Request) -> web.StreamResponse:
    imei = sanitize(request.match_info["imei"])
    label = sanitize(request.match_info["label"]).lower()
    name = sanitize(request.match_info["name"])
    path = STORE_DIR / imei / label / name
    url = await asyncio.to_thread(ARCHIVE.url, path) if ARCHIVE else None
    if url:
        raise web.HTTPFound(url)
    if not path.is_file():
        raise web.HTTPNotFound()
    return web.FileResponse(path)


def _label_time_ms(label):
    """Alarm identification number: termId[7] time-BCD[6] seq[1] count[1] rsv[1].
    Bytes 7..12 (hex offsets 14..26) are YYMMDDHHMMSS in BCD."""
    try:
        bcd = label[14:26]
        y, mo, d = 2000 + int(bcd[0:2]), int(bcd[2:4]), int(bcd[4:6])
        h, mi, s = int(bcd[6:8]), int(bcd[8:10]), int(bcd[10:12])
        import datetime
        # camera stamps local time (America/Sao_Paulo, UTC-3)
        return int((datetime.datetime(y, mo, d, h, mi, s) + datetime.timedelta(hours=3)).timestamp() * 1000)
    except (ValueError, IndexError):
        return None


async def handle_event_meta(request: web.Request) -> web.Response:
    """Traccar POSTs {imei, identifier, type, alarm, level, time} when it decodes
    an ADAS/DMS alarm - the label alone can't tell fatigue from lane departure."""
    # Read the raw body ourselves: some clients (Traccar's java.net.http client
    # attempting an h2c upgrade) send the POST with no Content-Length, so
    # request.json() sees an empty payload and the real bytes would otherwise
    # land in the keep-alive parser's tail and 500 the worker. Close the
    # connection after replying so a mis-framed tail can never be re-parsed.
    raw = await request.read()
    if not raw:
        log.warning("event meta: empty body from %s (no Content-Length?)", request.remote)
        resp = _ok("")
        resp.force_close()
        return resp
    try:
        body = json.loads(raw)
    except Exception:
        return _fail("bad json", 400)
    imei = sanitize(str(body.get("imei", "")))
    identifier = sanitize(str(body.get("identifier", ""))).lower()
    if not imei or not identifier:
        return _fail("imei and identifier required", 400)
    folder = STORE_DIR / imei / identifier
    meta = {k: body[k] for k in ("type", "alarm", "level", "time", "kind") if body.get(k) is not None}
    meta = await asyncio.to_thread(_merge_meta, folder, meta, True)
    request.app[EVENT_LISTINGS].invalidate(imei)
    if ARCHIVE:
        await asyncio.to_thread(ARCHIVE.safe_sync, folder / ".meta.json", True)
    log.info("event meta %s/%s %s", imei, identifier, meta)
    resp = _ok(identifier)
    resp.force_close()
    return resp


def _event_snapshot(imei):
    root = STORE_DIR / imei
    archived = ARCHIVE.objects(imei) if ARCHIVE else []
    remote_files = {}
    for obj in archived:
        parts = obj["Key"].split("/")
        if len(parts) == 4 and not parts[3].startswith(".") and not parts[3].endswith(".part"):
            remote_files.setdefault(parts[2], set()).add(parts[3])
    events = []
    if root.is_dir():
        with os.scandir(root) as directories:
            for entry in directories:
                if not entry.is_dir(follow_symlinks=False) or entry.name.startswith("_"):
                    continue
                names = remote_files.pop(entry.name, set())
                metadata = None
                try:
                    with os.scandir(entry.path) as files:
                        for file in files:
                            if file.name == ".meta.json":
                                metadata = file.path
                            elif not file.name.startswith(".") and not file.name.endswith(".part") and file.is_file(follow_symlinks=False):
                                names.add(file.name)
                except FileNotFoundError:
                    pass
                if not names and metadata is None:
                    continue
                event = {"identifier": entry.name, "time": _label_time_ms(entry.name),
                         "fileCount": len(names),
                         "hasVideo": any(n.lower().endswith((".mp4", ".h264")) for n in names)}
                if metadata:
                    try:
                        with open(metadata) as handle:
                            event.update({k: v for k, v in json.load(handle).items() if v is not None})
                    except (OSError, ValueError):
                        pass
                events.append(event)
    for label, names in remote_files.items():
        events.append({"identifier": label, "time": _label_time_ms(label),
                       "fileCount": len(names),
                       "hasVideo": any(n.lower().endswith((".mp4", ".h264")) for n in names)})
    events.sort(key=lambda e: e["time"] or 0, reverse=True)
    return json.dumps({"events": events})


async def handle_events(request: web.Request) -> web.Response:
    imei = sanitize(request.match_info["imei"])
    body = await request.app[EVENT_LISTINGS].get(imei)
    return web.Response(text=body, content_type="application/json")


EVENT_LISTINGS = web.AppKey("event_listings", EventListings)


async def listings_lifecycle(app):
    app[EVENT_LISTINGS] = EventListings(_event_snapshot)
    yield
    await app[EVENT_LISTINGS].close()


async def handle_health(_request: web.Request) -> web.Response:
    return web.json_response({"ok": True})


@web.middleware
async def cors(request: web.Request, handler):
    if request.method == "OPTIONS":
        response = web.Response(status=204)
    else:
        try:
            response = await handler(request)
        except web.HTTPException as exc:
            exc.headers["Access-Control-Allow-Origin"] = "*"
            raise
    response.headers["Access-Control-Allow-Origin"] = "*"
    response.headers.setdefault("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
    response.headers.setdefault("Access-Control-Allow-Headers", "*")
    return response


async def archive_lifecycle(app):
    global ARCHIVE
    bucket = os.getenv("ATTACHMENTS_S3_BUCKET")
    if not bucket:
        yield
        return
    ARCHIVE = Archive(STORE_DIR, bucket)
    await asyncio.to_thread(ARCHIVE.restore_metadata)
    worker = threading.Thread(target=ARCHIVE.run, daemon=True)
    worker.start()
    log.info("S3 attachment archive enabled bucket=%s", bucket)
    yield
    ARCHIVE.stop.set()
    await asyncio.to_thread(worker.join)


def build_app() -> web.Application:
    app = web.Application(client_max_size=MAX_BYTES + 1024 * 1024, middlewares=[cors])
    app.cleanup_ctx.append(archive_lifecycle)
    app.cleanup_ctx.append(listings_lifecycle)
    app.router.add_post("/upload", handle_upload)
    app.router.add_post("/event", handle_event_meta)
    for pattern in ("/attachments/{imei}", "/attachments/{imei}/"):
        app.router.add_get(pattern, handle_events)
    for pattern in ("/attachments/{imei}/{label}", "/attachments/{imei}/{label}/"):
        app.router.add_get(pattern, handle_list)
    app.router.add_get("/attachments/{imei}/{label}/{name}", handle_file)
    app.router.add_get("/health", handle_health)
    return app


if __name__ == "__main__":
    (STORE_DIR / "_pending").mkdir(parents=True, exist_ok=True)
    log.info("attachment sink on :%d  store=%s", PORT, STORE_DIR)
    web.run_app(build_app(), host="0.0.0.0", port=PORT, print=None)
