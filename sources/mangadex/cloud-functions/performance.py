"""Bounded image pipeline and shared cache/coordination (Python 3.10+).

SQLite commits are atomic; leases are owner checked and expire after process exit.
No request performs background work after returning. Redis is opt-in, fail closed
for coordination, and never silently falls back to uncoordinated upstream traffic.
"""
import contextlib
import gzip
import hashlib
import io
import json
import logging
import math
import os
import re
import sqlite3
import struct
import threading
import time
import uuid
from functools import wraps
from collections import OrderedDict, Counter
from urllib.parse import urlsplit

import requests
from flask import Flask, Response, g, jsonify, request, has_request_context
from PIL import Image, UnidentifiedImageError
from requests.adapters import HTTPAdapter
from werkzeug.exceptions import HTTPException

from i18n import tr

VERSION = "indexed8-v3"

# 旧客户端只会发送 ifLVGL；REDMI Watch 5（eSIM 的 product 为 o65m）只认
# v9 头部，其余按 v8 兜底。
LEGACY_LVGL9_PRODUCTS = re.compile(r"(?:REDMI WATCH 5(?:\s|$)|O65M(?:\s|$))")


def env_int(name, default, minimum=1):
    value = int(os.environ.get(name, default))
    if value < minimum:
        raise ValueError(f"{name} must be >= {minimum}")
    return value


class ServiceError(Exception):
    def __init__(self, status, message, retry_after=None):
        super().__init__(message)
        self.status, self.message, self.retry_after = status, message, retry_after


def remaining():
    deadline = getattr(g, "deadline", None) if has_request_context() else None
    left = deadline - time.monotonic() if deadline else 16
    if left <= 0:
        raise ServiceError(503, tr("budget"), 2)
    return left


def public_url():
    configured = os.environ.get("PUBLIC_URL", "").rstrip("/")
    if configured:
        return configured
    host = (request.headers.get("Eo-Pages-Host") or
            request.headers.get("X-Forwarded-Host") or request.host).split(",")[0].strip()
    proto = "https" if request.headers.get("Eo-Pages-Host") else (
        request.headers.get("X-Forwarded-Proto") or request.scheme).split(",")[0].strip()
    prefix = os.environ.get("PATH_PREFIX", request.script_root).rstrip("/")
    return f"{proto}://{host}{prefix}"


def identity():
    # Never put raw credentials in disk keys, logs or diagnostics.
    if not has_request_context():
        return "anonymous"
    return hashlib.sha256((request.headers.get("Cookie", "") + "\0" +
                           request.headers.get("Authorization", "")).encode()).hexdigest()


def legacy_lvgl_version():
    """Infer the LVGL version for clients that only send ifLVGL.

    Such clients predate the lvgl=<8|9> parameter. v8 is the compatible
    default; REDMI Watch 5 / 5 eSIM firmware only decodes the v9 header, so
    those products are detected from the standard User-Agent product field
    (the eSIM reports product ``o65m`` rather than its marketing name).
    """
    fields = request.headers.get("User-Agent", "").split("/")
    product = fields[1].strip().upper() if len(fields) > 1 else ""
    return 9 if LEGACY_LVGL9_PRODUCTS.match(product) else 8


def image_params(default_width=600):
    def integer(primary, alias, default, upper):
        raw = request.args.get(primary, request.args.get(alias, str(default)))
        if not raw or not raw.isascii() or not raw.isdecimal() or not 1 <= int(raw) <= upper:
            raise ServiceError(400, tr("integer", name=primary, maximum=upper))
        return int(raw)
    def flag(name):
        raw = request.args.get(name, "0").lower()
        if raw not in ("0", "false", "no", "off", "1", "true", "yes", "on"):
            raise ServiceError(400, tr("boolean", name=name))
        return raw in ("1", "true", "yes", "on")
    width = integer("width", "w", default_width, 2047)
    quality = integer("quality", "q", 50, 100)
    use_lvgl, png = flag("ifLVGL"), flag("ifPNG")
    lvgl_raw = request.args.get("lvgl")
    if lvgl_raw is None:
        lvgl_major = legacy_lvgl_version()
    elif lvgl_raw in ("8", "9"):
        lvgl_major = int(lvgl_raw)
    else:
        raise ServiceError(400, tr("lvgl_invalid"))
    fmt = ("lvgl9" if lvgl_major == 9 else "lvgl") if use_lvgl else "png" if png else "jpeg"
    return width, quality, fmt


class Store:
    def __init__(self):
        self.memory = OrderedDict()
        self.memory_bytes = 0
        self.guard = threading.RLock()
        self.stats = Counter()
        self.max_memory = env_int("MEMORY_CACHE_BYTES", 64 * 1024**2, 0)
        self.max_disk = env_int("DISK_CACHE_BYTES", 5 * 1024**3, 0)
        self.path = os.environ.get("CACHE_DB", "")
        self.redis = None
        if os.environ.get("REDIS_URL"):
            import redis
            self.redis = redis.Redis.from_url(os.environ["REDIS_URL"],
                socket_timeout=0.5, socket_connect_timeout=0.5)
        self.namespace = os.environ.get("CACHE_NAMESPACE", "mangadex")
        if self.path:
            os.makedirs(os.path.dirname(os.path.abspath(self.path)), exist_ok=True)
            deadline = time.monotonic() + 3
            while True:
                try:
                    with self.connect() as db:
                        db.execute("PRAGMA journal_mode=WAL")
                        db.execute("CREATE TABLE IF NOT EXISTS cache (k TEXT PRIMARY KEY, v BLOB, expires REAL, size INTEGER, touched REAL)")
                        db.execute("CREATE INDEX IF NOT EXISTS cache_expiry ON cache(expires)")
                        db.execute("CREATE TABLE IF NOT EXISTS lease (k TEXT PRIMARY KEY, owner TEXT, expires REAL)")
                        db.execute("CREATE TABLE IF NOT EXISTS rate (k TEXT PRIMARY KEY, next REAL)")
                    break
                except sqlite3.OperationalError as e:
                    if "locked" not in str(e).lower() or time.monotonic() >= deadline:
                        raise
                    time.sleep(.05)
        self.leases, self.rates = {}, {}

    @contextlib.contextmanager
    def connect(self):
        db = sqlite3.connect(self.path, timeout=0.5)
        try:
            with db:
                yield db
        finally:
            db.close()

    def key(self, kind, value):
        return self.namespace + ":" + kind + ":" + hashlib.sha256(
            json.dumps(value, sort_keys=True, ensure_ascii=False).encode()).hexdigest()

    def remember(self, key, body, expires):
        if len(body) > self.max_memory:
            return
        with self.guard:
            old = self.memory.pop(key, None)
            if old:
                self.memory_bytes -= len(old[0])
            self.memory[key] = (body, expires)
            self.memory_bytes += len(body)
            while self.memory_bytes > self.max_memory:
                _, entry = self.memory.popitem(last=False)
                self.memory_bytes -= len(entry[0])

    def get(self, key):
        now = time.time()
        with self.guard:
            entry = self.memory.pop(key, None)
            if entry and entry[1] > now:
                self.memory[key] = entry
                self.stats["memory_hit"] += 1
                return entry[0], "MEMORY"
            if entry:
                self.memory_bytes -= len(entry[0])
        if self.path:
            try:
                with self.connect() as db:
                    row = db.execute("SELECT v,expires FROM cache WHERE k=? AND expires>?", (key, now)).fetchone()
                if row:
                    self.remember(key, row[0], row[1])
                    self.stats["disk_hit"] += 1
                    return row[0], "DISK"
            except sqlite3.Error:
                self.stats["cache_error"] += 1
        if self.redis:
            try:
                body = self.redis.get(key)
                if body:
                    # Do not outlive the authoritative Redis TTL in local memory.
                    ttl = self.redis.ttl(key)
                    if ttl > 0:
                        self.remember(key, body, now + ttl)
                        return body, "REDIS"
            except Exception:
                self.stats["cache_error"] += 1
        return None, "MISS"

    def put(self, key, body, ttl):
        now = time.time()
        if self.path and len(body) <= self.max_disk:
            try:
                with self.connect() as db:
                    db.execute("DELETE FROM cache WHERE expires<=?", (now,))
                    db.execute("INSERT OR REPLACE INTO cache VALUES (?,?,?,?,?)", (key, body, now + ttl, len(body), now))
                    size = db.execute("SELECT COALESCE(SUM(size),0) FROM cache").fetchone()[0]
                    if size > self.max_disk:
                        for victim, n in db.execute("SELECT k,size FROM cache ORDER BY touched").fetchall():
                            db.execute("DELETE FROM cache WHERE k=?", (victim,))
                            size -= n
                            if size <= self.max_disk:
                                break
            except sqlite3.Error:
                self.stats["cache_error"] += 1
        if self.redis:
            try:
                self.redis.set(key, body, ex=max(1, int(ttl)))
            except Exception:
                self.stats["cache_error"] += 1
        self.remember(key, body, now + ttl)

    def delete(self, key):
        with self.guard:
            entry = self.memory.pop(key, None)
            if entry:
                self.memory_bytes -= len(entry[0])
        if self.path:
            with self.connect() as db:
                db.execute("DELETE FROM cache WHERE k=?", (key,))
        if self.redis:
            self.redis.delete(key)

    def claim(self, key, owner):
        now, ttl = time.time(), env_int("LEASE_SECONDS", 90)
        try:
            if self.redis:
                return bool(self.redis.set("lease:" + key, owner, nx=True, ex=ttl))
            if self.path:
                with self.connect() as db:
                    db.execute("BEGIN IMMEDIATE")
                    db.execute("DELETE FROM lease WHERE expires<=?", (now,))
                    return db.execute("INSERT OR IGNORE INTO lease VALUES (?,?,?)", (key, owner, now + ttl)).rowcount == 1
            with self.guard:
                entry = self.leases.get(key)
                if entry and entry[1] > now:
                    return False
                self.leases[key] = (owner, now + ttl)
                return True
        except Exception as e:
            raise ServiceError(503, tr("coordination"), 2) from e

    def release(self, key, owner):
        try:
            if self.redis:
                self.redis.eval("if redis.call('get',KEYS[1]) == ARGV[1] then return redis.call('del',KEYS[1]) end return 0", 1, "lease:" + key, owner)
            elif self.path:
                with self.connect() as db:
                    db.execute("DELETE FROM lease WHERE k=? AND owner=?", (key, owner))
            else:
                with self.guard:
                    if self.leases.get(key, (None,))[0] == owner:
                        self.leases.pop(key, None)
        except Exception:
            self.stats["release_error"] += 1  # Expiring lease recovers after failure.

    def rate(self, name, interval):
        key, now = self.namespace + ":rate:" + name, time.time()
        wait_limit = min(1.0, remaining())
        try:
            if self.redis:
                delay = float(self.redis.eval("local n=tonumber(redis.call('get',KEYS[1]) or ARGV[1]); local d=math.max(0,n-tonumber(ARGV[1])); if d<=tonumber(ARGV[3]) then redis.call('set',KEYS[1],math.max(n,tonumber(ARGV[1]))+tonumber(ARGV[2]),'EX',120) end return tostring(d)", 1, key, now, interval, wait_limit))
            elif self.path:
                with self.connect() as db:
                    db.execute("BEGIN IMMEDIATE")
                    row = db.execute("SELECT next FROM rate WHERE k=?", (key,)).fetchone()
                    next_at = max(now, row[0] if row else now)
                    delay = next_at - now
                    if delay <= wait_limit:
                        db.execute("INSERT OR REPLACE INTO rate VALUES (?,?)", (key, next_at + interval))
            else:
                with self.guard:
                    next_at = max(now, self.rates.get(key, now))
                    delay = next_at - now
                    if delay <= wait_limit:
                        self.rates[key] = next_at + interval
        except Exception as e:
            raise ServiceError(503, tr("rate_state"), 2) from e
        if delay > wait_limit:
            raise ServiceError(429, tr("rate_limited"), math.ceil(delay))
        if delay:
            time.sleep(delay)

    def load(self, key, loader, ttl):
        body, hit = self.get(key)
        if body is not None:
            return body, hit
        owner, started = uuid.uuid4().hex, time.monotonic()
        while not self.claim(key, owner):
            body, hit = self.get(key)
            if body is not None:
                return body, hit
            if time.monotonic() - started > min(8, remaining()):
                raise ServiceError(503, tr("inflight"), 2)
            time.sleep(0.04)
        try:
            body, hit = self.get(key)
            if body is not None:
                return body, hit
            failure, _ = self.get("failure:" + key)
            if failure:
                status, message = json.loads(failure)
                raise ServiceError(status, message, 2)
            body = loader()
            self.put(key, body, ttl)
            self.stats["generated"] += 1
            return body, "MISS"
        except ServiceError as e:
            if e.status in (429, 502, 503):
                self.put("failure:" + key, json.dumps([e.status, e.message]).encode(), 2)
            raise
        finally:
            self.release(key, owner)

    def memo(self, kind, value, loader, ttl=300):
        key = self.key(kind, value)
        data, _ = self.load(key, lambda: json.dumps(loader(), ensure_ascii=False).encode(), ttl)
        return json.loads(data)


store = Store()


def memoized(kind, ttl=300):
    def decorate(function):
        @wraps(function)
        def wrapped(*args, **kwargs):
            # MangaDex metadata calls never forward client credentials. Language
            # is an explicit argument; public AtHome metadata can merge globally.
            return store.memo(kind, [args, kwargs, "public"], lambda: function(*args, **kwargs), ttl)
        return wrapped
    return decorate


_sessions = threading.local()
_cold = threading.BoundedSemaphore(env_int("IMAGE_CONCURRENCY", 1))


def session():
    if not hasattr(_sessions, "value"):
        s = requests.Session()
        adapter = HTTPAdapter(pool_connections=8, pool_maxsize=4, max_retries=0, pool_block=True)
        s.mount("https://", adapter)
        s.mount("http://", adapter)
        _sessions.value = s
    _sessions.value.cookies.clear()
    return _sessions.value


def download(url, headers=None):
    if urlsplit(url).scheme not in ("https", "http"):
        raise ServiceError(400, tr("image_scheme"))
    limit = env_int("MAX_DOWNLOAD_BYTES", 20 * 1024**2)
    try:
        with session().get(url, headers=headers, stream=True, timeout=(min(3, remaining()), min(4, remaining()))) as response:
            if response.status_code != 200:
                raise ServiceError(response.status_code if response.status_code in (403, 404, 410, 429) else 502,
                                   tr("image_upstream", status=response.status_code), response.headers.get("Retry-After"))
            declared = response.headers.get("Content-Length", "")
            if declared.isdigit() and int(declared) > limit:
                raise ServiceError(413, tr("download_budget"))
            output = bytearray()
            for chunk in response.iter_content(64 * 1024):
                remaining()
                if len(output) + len(chunk) > limit:
                    raise ServiceError(413, tr("download_budget"))
                output.extend(chunk)
            store.stats["downloads"] += 1
            return bytes(output)
    except requests.RequestException as e:
        raise ServiceError(502, tr("image_network")) from e


def rgb(image):
    if image.mode in ("RGBA", "LA") or "transparency" in image.info:
        with image.convert("RGBA") as rgba:
            background = Image.new("RGB", image.size, "white")
            with rgba.getchannel("A") as alpha:
                background.paste(rgba, mask=alpha)
            return background
    return image.convert("RGB")


def lvgl(image, version=8):
    w, h = image.size
    if not (1 <= w <= 2047 and 1 <= h <= 2047):
        raise ServiceError(413, tr("lvgl_dimensions"))
    if version not in (8, 9):
        raise ServiceError(400, tr("lvgl_invalid"))
    with image.quantize(colors=256, method=Image.Quantize.MEDIANCUT) as indexed:
        palette = indexed.getpalette() or []
        if version == 9:
            header = struct.pack("<BBHHHHH", 0x19, 10, 0, w, h, w, 0)
        else:
            header = struct.pack("<I", 10 | w << 10 | h << 21)
        output = bytearray(header)
        for i in range(256):
            r, green, b = (palette[i*3:i*3+3] if i*3+2 < len(palette) else (0, 0, 0))
            output.extend((b, green, r, 255))
        output.extend(indexed.tobytes())
    assert len(output) == (1036 if version == 9 else 1028) + w * h
    return bytes(output)


def encode(data, params, crop=None):
    width, quality, fmt = params
    is_lvgl = fmt in ("lvgl", "lvgl8", "lvgl9")
    limit = env_int("MAX_IMAGE_PIXELS", 32_000_000)
    Image.MAX_IMAGE_PIXELS = limit
    try:
        with Image.open(io.BytesIO(data)) as original:
            ow, oh = original.size
            if ow * oh > limit or ow < 1 or oh < 1:
                raise ServiceError(413, tr("decode_budget"))
            original.load()
            with rgb(original) as normalized:
                if crop:
                    x, y, w, h = crop
                    if min(x, y) < 0 or min(w, h) < 1 or x+w > ow or y+h > oh:
                        raise ServiceError(400, tr("crop_invalid"))
                    working = normalized.crop((x, y, x+w, y+h))
                else:
                    working = normalized.copy()
                with working:
                    cap = 2047 if is_lvgl else env_int("MAX_OUTPUT_HEIGHT", 2047)
                    ratio = min(1, width / working.width, cap / working.height)
                    size = (max(1, int(working.width * ratio)), max(1, int(working.height * ratio)))
                    with working.resize(size, Image.Resampling.LANCZOS) as resized:
                        if is_lvgl:
                            body = lvgl(resized, 9 if fmt == "lvgl9" else 8)
                        else:
                            output = io.BytesIO()
                            if fmt == "png":
                                with resized.quantize(colors=max(16, min(256, int(16 + quality*2.4)))) as indexed:
                                    indexed.save(output, "PNG", compress_level=9)
                            else:
                                resized.save(output, "JPEG", quality=quality, optimize=True)
                            body = output.getvalue()
        max_bytes = env_int("MAX_OUTPUT_BYTES", 4 * 1024**2)
        if len(body) > max_bytes:
            raise ServiceError(413, tr("output_budget"))
        store.stats["encodes"] += 1
        info = {"type": "application/octet-stream" if is_lvgl else {"png": "image/png", "jpeg": "image/jpeg"}[fmt],
                "sha256": hashlib.sha256(body).hexdigest(),
                "original": f"{ow}x{oh}", "actual": f"{size[0]}x{size[1]}"}
        header = json.dumps(info).encode()
        return struct.pack("<I", len(header)) + header + body
    except (Image.DecompressionBombError, Image.DecompressionBombWarning) as e:
        raise ServiceError(413, tr("decode_budget")) from e
    except (UnidentifiedImageError, OSError, ValueError) as e:
        raise ServiceError(502, tr("decode_failed")) from e


@contextlib.contextmanager
def cold_slot():
    if not _cold.acquire(timeout=min(1, remaining())):
        raise ServiceError(503, tr("image_busy"), 2)
    owner, key = uuid.uuid4().hex, None
    try:
        for i in range(env_int("IMAGE_GLOBAL_CONCURRENCY", 2)):
            candidate = store.namespace + ":slot:" + str(i)
            if store.claim(candidate, owner):
                key = candidate
                break
        if key is None:
            raise ServiceError(503, tr("image_busy"), 2)
        yield
    finally:
        if key:
            store.release(key, owner)
        _cold.release()


def serve(identity_value, loader, default_width=600, crop=None, ttl=86400):
    params = image_params(default_width)
    # 未带 lvgl 的旧客户端按 User-Agent 推断版本，同一 URL 可能因机型返回
    # v8 或 v9；不能让共享 CDN 把一个机型的结果复用给另一个机型。
    inferred_lvgl = params[2] in ("lvgl", "lvgl9") and "lvgl" not in request.args
    key = store.key("image", [VERSION, identity_value, identity(), params, crop])
    def generate():
        with cold_slot():
            return encode(loader(), params, crop)
    result, hit = store.load(key, generate, ttl)
    try:
        n = struct.unpack("<I", result[:4])[0]
        info = json.loads(result[4:4+n])
        body = result[4+n:]
        if not body or n > 2048 or hashlib.sha256(body).hexdigest() != info.get("sha256"):
            raise ValueError("bad cache record")
    except (ValueError, KeyError, struct.error):
        store.delete(key)
        raise ServiceError(503, tr("cache_corrupt"), 1)
    etag = f'"{info.get("sha256", "")[:32]}"' if info.get("sha256") else None
    if_none_match = request.headers.get("If-None-Match")
    if etag and if_none_match and etag in [tag.strip() for tag in if_none_match.split(",")]:
        res = Response(status=304)
        res.headers["ETag"] = etag
        res.headers["Cache-Control"] = "private, no-store" if inferred_lvgl else "public, max-age=86400"
        res.headers["CDN-Cache-Control"] = res.headers["Cache-Control"]
        return res
    response = Response(body, content_type=info["type"])
    response.headers.update({"Content-Length": str(len(body)), "X-Image-Original-Size": info["original"],
                             "X-Image-Actual-Size": info["actual"], "X-Image-Version": VERSION})
    if inferred_lvgl:
        response.headers["Cache-Control"] = "private, no-store"
        response.headers["CDN-Cache-Control"] = "private, no-store"
    if etag:
        response.headers["ETag"] = etag
    if os.environ.get("CACHE_DIAGNOSTICS", "1") == "1":
        response.headers["X-Cache"] = hit
    return response


def _accepts_gzip():
    for item in request.headers.get("Accept-Encoding", "").split(","):
        encoding, _, params = item.partition(";")
        if encoding.strip().lower() != "gzip":
            continue
        q = next((p.split("=", 1)[1].strip() for p in params.split(";") if p.strip().lower().startswith("q=")), "1")
        try:
            if float(q) > 0:
                return True
        except ValueError:
            return True
    return False


def _flask(name):
    return Flask(name)


def create_app(name):
    app = _flask(name)  # Auxiliary module must not look like an EdgeOne entry.
    app.json.ensure_ascii = False
    original_wsgi = app.wsgi_app
    def path_fix(environ, start_response):
        for key in ("PATH_INFO", "SCRIPT_NAME", "QUERY_STRING"):
            value = environ.get(key, "")
            try:
                value.encode("latin1")
            except UnicodeEncodeError:
                environ[key] = value.encode("utf8").decode("latin1")
        return original_wsgi(environ, start_response)
    app.wsgi_app = path_fix
    @app.before_request
    def begin():
        g.deadline = time.monotonic() + env_int("REQUEST_BUDGET_SECONDS", 16)
    @app.after_request
    def cache_policy(response):
        if request.headers.get("Cookie") or request.headers.get("Authorization"):
            policy = "private, no-store"
        elif response.status_code >= 400:
            policy = "no-store"
        elif response.headers.get("Cache-Control", "").startswith("private"):
            policy = response.headers["Cache-Control"]
        elif response.mimetype in ("image/jpeg", "image/png", "application/octet-stream"):
            policy = "public, max-age=86400"
        else:
            policy = "private, no-cache"  # Language/UA-dependent metadata.
        response.headers["Cache-Control"] = policy
        response.headers["CDN-Cache-Control"] = policy
        if response.status_code in (429, 503) and "Retry-After" not in response.headers:
            response.headers["Retry-After"] = "2"
        if response.is_json and response.status_code >= 400:
            data = response.get_json(silent=True) or {}
            payload = json.dumps({"code": response.status_code,
                "message": data.get("message") or data.get("error") or "请求失败"}, ensure_ascii=False).encode()
            if (request.method != "HEAD" and _accepts_gzip()
                    and "Content-Encoding" not in response.headers):
                response.set_data(gzip.compress(payload))
                response.headers["Content-Encoding"] = "gzip"
                response.vary.add("Accept-Encoding")
            else:
                response.set_data(payload)
        return response
    @app.errorhandler(ServiceError)
    def error(e):
        response = jsonify(code=e.status, message=e.message)
        response.status_code = e.status
        if e.retry_after:
            response.headers["Retry-After"] = str(e.retry_after)
        return response
    @app.errorhandler(HTTPException)
    def http_error(e):
        status = e.code or 500
        message = tr("route_not_found") if status == 404 else tr("method_not_allowed") if status == 405 else tr("http_error", status=status)
        return jsonify(code=status, message=message), status
    @app.errorhandler(Exception)
    def unexpected_error(e):
        logging.getLogger(__name__).exception("Unhandled request error")
        return jsonify(code=500, message=tr("internal_error")), 500
    @app.get("/health/runtime")
    def runtime_health():
        return jsonify(status="ok", processor=VERSION, cache="sqlite" if store.path else "memory",
                       coordination="redis" if store.redis else "sqlite" if store.path else "process",
                       memory_bytes=store.memory_bytes, counters=dict(store.stats))
    return app
