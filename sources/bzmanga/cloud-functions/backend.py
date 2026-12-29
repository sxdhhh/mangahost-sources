# 包子漫画（cn.bzmanga.com）RESTful 漫画源
#
# 遵循 bandcomic RESTful 漫画源规范（与快看 / MangaDex 等源同一套协议）：
#
#   GET /config                             -> 源清单（App / 手表据此发现源）
#   GET /health                             -> 健康检查
#   GET /search/<text>/<page>                -> 搜索 {page, has_more, results[]}
#   GET /comic/<id>                          -> 详情 {item_id,name,cover,tags,total_chapters,...}
#   GET /photo/<id>/chapter/<n>              -> 章节图片列表 {title, images[{url}]}
#   GET /photo/<id>/chapter/<n>/<page>       -> 单页图片二进制
#   GET /image/cover/<id>/<filename>         -> 封面图片二进制（支持 width/quality/ifPNG）
#
# 站点结构（2026-12 实测）：
#   搜索：   https://cn.bzmanga.com/squery/search_comic?q=<kw>
#             -> {result:true, data:[{comic_id,name,author,topic_img,description,type}]}
#   章节：   https://cn.bzmanga.com/squery/comic_chapters?comic_id=<id>
#             -> {result:true, data:[{section, chapters:[[title, pageCount], ...]}]}
#   详情：   https://cn.bzmanga.com/comic/<id>     (SSR 页，含完整 og:novel:* meta)
#   章节页： https://cn.bzmanga.com/comic/chapter/<id>/<section>_<index>.html
#             (section 为空记作 0；index 从 1 开始；图片在 amp-img 的 data-src)
#   图片：   https://s2.bzcdn.net/scomic/<id>/<section>/<index>-<hash>/<page>.jpg
#   封面：   https://static-tw.baozimh.com/cover/<id>.jpg?w=&h=&q=
#
# 只用 Flask + requests，确保在 App 内置 Python 里可直接 `from backend import app` 启动。

import io
import os
import re
import struct
import threading
import time
from urllib.parse import quote, unquote

import requests
from flask import Flask, Response, jsonify, request

# 2026-12-26：正文图片要按 bandcomic 手表协议支持 ifLVGL/width/quality/ifPNG。
# 原来直接返回上游字节（bzmanga 的 CDN 实际是 WebP，扩展名还叫 .jpg），
# 手表固件解不了 WebP → 阅读页 "本页图片格式与当前手表不相容"（localImageInvalid）。
try:
    from PIL import Image
except Exception:  # pragma: no cover
    Image = None

app = Flask(__name__)
app.debug = False
try:
    app.json.ensure_ascii = False
except Exception:
    pass

UPSTREAM = os.environ.get("BZM_HOST", "").rstrip("/") or "https://cn.bzmanga.com"
APP_NAME = "BZManga"
SOURCE_NAME = "包子漫画"
UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/126.0 Safari/537.36")
CONNECT_TIMEOUT = 10
READ_TIMEOUT = 25
CACHE_TTL = int(os.environ.get("BZ_CACHE_TTL", "3600"))
PAGE_SIZE = int(os.environ.get("BZ_PAGE_SIZE", "20"))
COVER_HOST = "https://static-tw.baozimh.com"

_session = requests.Session()
_session.headers.update({"User-Agent": UA, "Accept-Language": "zh-CN,zh;q=0.9"})


class ServiceError(Exception):
    def __init__(self, status, message, retry_after=None):
        super().__init__(message)
        self.status = status
        self.message = message
        self.retry_after = retry_after


@app.errorhandler(ServiceError)
def _on_service_error(e):
    resp = jsonify(code=e.status, message=e.message)
    resp.status_code = e.status
    if e.retry_after:
        resp.headers["Retry-After"] = e.retry_after
    return resp


@app.errorhandler(Exception)
def _on_unexpected(e):
    app.logger.exception("unexpected error")
    return jsonify(code=500, message="服务内部错误: %s" % e), 500


# ------------------------------------------------------------------ helpers
def public_url():
    if os.environ.get("PUBLIC_URL"):
        return os.environ["PUBLIC_URL"].rstrip("/")
    host = (request.headers.get("X-Forwarded-Host")
            or request.headers.get("Host")
            or request.host).split(",")[0].strip()
    proto = (request.headers.get("X-Forwarded-Proto") or request.scheme).split(",")[0].strip()
    prefix = os.environ.get("PATH_PREFIX", "").rstrip("/")
    return "%s://%s%s" % (proto, host, prefix)


_cache = {}
_cache_lock = threading.Lock()


def cached(key, ttl, producer):
    now = time.time()
    with _cache_lock:
        hit = _cache.get(key)
        if hit and hit[0] > now:
            return hit[1]
    value = producer()
    with _cache_lock:
        _cache[key] = (now + ttl, value)
    return value


def upstream_get(url, params=None, referer=None, binary=False):
    headers = {}
    if referer:
        headers["Referer"] = referer
    try:
        # 2026-12-29：新站有 gatekeeper，403 challenge_required 时自动解 PoW 重试
        base = "%s://%s" % (url.split("://")[0], url.split("://")[1].split("/")[0])
        path = url[len(base):] or "/"
        r = _gk_get(base, path, params=params, headers=headers)
        if r.status_code != 200:
            raise ServiceError(502 if r.status_code >= 500 else r.status_code,
                               "上游 %s: %s" % (r.status_code, url),
                               r.headers.get("Retry-After"))
        return r.content if binary else r.text
    except requests.RequestException as e:
        raise ServiceError(502, "上游请求失败: %s" % e)


# ------------------------------------------------------ 动态域名 / 图片主机解析（2026-12-28）
#
# 包子漫画的上游域名和图片 CDN 会换：
#   2026-12-28 实测 s1/s2.bzcdn.net 的 TLS 握手被直接切断（SSL_ERROR_SYSCALL）
#   → 章节图全 502；而 static-tw.baozimh.com 对**同样的 /scomic/ 路径**仍然 200。
#   页面 www.baozimh.com 也已 302 到 cn.bzmgcn.com（该站有 gatekeeper 挑战，纯 API 请求 403）。
#
# 所以不再写死，改成「候选表 + 实测 + 落盘缓存」：
#   - 站点：逐个探 /squery/search_comic，第一个 200 的用；
#   - 图片：用真实图片 URL 逐个候选主机替换 host 探，第一个 200 且魔数是图片的用。
# 结果缓存 RESOLVE_TTL（默认 6h）。环境变量可强制覆盖：BZM_HOST / BZM_IMG_HOST。
SITE_CANDIDATES = [
    "https://cn.cnbzmg.com",
    "https://cn.bzmgcn.com",
    "https://cn.bzmanga.com",
    "https://www.bzmanga.com",
    "https://www.baozimh.com",
    "https://cn.baozimh.com",
    "https://www.bzmgcn.com",
    "https://tw.baozimh.com",
    "https://bzmanga.com",
    "https://bzmgcn.com",
]
IMG_HOST_CANDIDATES = [
    "https://static-tw.baozimh.com",
    "https://static-tw.bzmgcn.com",
    "https://s1.bzcdn.net",
    "https://s2.bzcdn.net",
    "https://s3.bzcdn.net",
    "https://s4.bzcdn.net",
    "https://s5.bzcdn.net",
    "https://static.bzmgcn.com",
]
COVER_HOST_FALLBACKS = [
    "https://static-tw.baozimh.com",
    "https://www.baozimh.com",
    "https://static.bzmgcn.com",
]
RESOLVE_TTL = int(os.environ.get("BZ_RESOLVE_TTL", "21600"))
FORCE_UPSTREAM = os.environ.get("BZM_HOST", "").rstrip("/")
FORCE_IMG_HOST = os.environ.get("BZM_IMG_HOST", "").rstrip("/")

_resolve_lock = threading.Lock()
_resolve_state = {"site": None, "img": None, "ts": 0.0, "img_ts": 0.0}


def _resolve_cache_path():
    import tempfile
    return os.path.join(tempfile.gettempdir(), "bzmanga-resolve.json")


def _load_resolve_cache():
    import json
    try:
        with open(_resolve_cache_path(), "r", encoding="utf-8") as f:
            data = json.load(f)
        now = time.time()
        if data.get("site") and now - float(data.get("ts") or 0) < RESOLVE_TTL:
            _resolve_state["site"] = data["site"]
            _resolve_state["ts"] = float(data.get("ts") or 0)
        if data.get("img") and now - float(data.get("img_ts") or 0) < RESOLVE_TTL:
            _resolve_state["img"] = data["img"]
            _resolve_state["img_ts"] = float(data.get("img_ts") or 0)
    except Exception:
        pass


def _save_resolve_cache():
    import json
    try:
        with open(_resolve_cache_path(), "w", encoding="utf-8") as f:
            json.dump(_resolve_state, f)
    except Exception:
        pass


# ------------------------------------------------------ gatekeeper PoW 挑战（2026-12-29）
#
# 新站（cn.cnbzmg.com / cn.bzmgcn.com）全站挂了 gatekeeper：
#   403 {"challenge_url":"/__gatekeeper_challenge/start?return=...","error":"challenge_required"}
# 挑战页内联脚本给出 challengeId / ticket / difficultyBits，worker.js 的算法是：
#   sha256("gatekeeper-pow-v1:" + challengeId + ":" + nonce) 的前 difficultyBits 位为 0
# 把 nonce POST 到 /__gatekeeper_challenge/verify 就拿到 __Host-gk_clearance_* cookie。
# 实测（difficultyBits=16）平均 6 万次哈希，Python 约 0.1s，完全可接受。
# 注意：clearance cookie 是 __Host- 前缀，按 host 隔离 → 每个站点一个 Session。
_gk_sessions = {}
_gk_lock = threading.Lock()


def _gk_leading_zero_bits(data):
    n = 0
    for x in data:
        if x == 0:
            n += 8
            continue
        for bit in range(7, -1, -1):
            if (x >> bit) & 1 == 0:
                n += 1
            else:
                return n
        return n
    return n


def _gk_session(base):
    with _gk_lock:
        s = _gk_sessions.get(base)
        if s is None:
            s = requests.Session()
            s.headers.update({"User-Agent": UA, "Accept-Language": "zh-CN,zh;q=0.9"})
            _gk_sessions[base] = s
        return s


def _gk_solve(base, return_path="/"):
    """解一次 gatekeeper PoW，成功返回 True（cookie 已写入该 host 的 Session）。"""
    import hashlib
    from urllib.parse import quote
    s = _gk_session(base)
    url = "%s/__gatekeeper_challenge/start?return=%s" % (base, quote(return_path, safe=""))
    try:
        r = s.get(url, timeout=15)
    except Exception:
        return False
    if r.status_code != 200:
        return False
    m = re.search(r'challengeId:"([^"]+)".*?ticket:"([^"]+)".*?difficultyBits:(\d+)', r.text, re.S)
    if not m:
        return False
    cid, ticket, bits = m.group(1), m.group(2), int(m.group(3))
    prefix = "gatekeeper-pow-v1:" + cid + ":"
    nonce = 0
    while nonce < 5_000_000:
        h = hashlib.sha256((prefix + str(nonce)).encode()).digest()
        if _gk_leading_zero_bits(h) >= bits:
            break
        nonce += 1
    else:
        return False
    try:
        r2 = s.post(base + "/__gatekeeper_challenge/verify",
                    json={"challenge_id": cid, "ticket": ticket, "nonce": str(nonce)},
                    headers={"Origin": base, "Referer": url}, timeout=15)
    except Exception:
        return False
    return r2.status_code == 200 and "passed" in r2.text


def _gk_get(base, path, params=None, headers=None, timeout=(CONNECT_TIMEOUT, READ_TIMEOUT)):
    """带 gatekeeper 自愈的 GET：403 challenge_required → 解挑战 → 重试一次。"""
    s = _gk_session(base)
    url = path if path.startswith("http") else base + path
    r = s.get(url, params=params, headers=headers or {}, timeout=timeout)
    if r.status_code == 403 and "challenge_required" in r.text[:200]:
        if _gk_solve(base, path if not path.startswith("http") else "/"):
            r = s.get(url, params=params, headers=headers or {}, timeout=timeout)
    return r


def _probe_head(url, timeout=8, referer=None):
    """取 URL 前 32 字节；不可用返回 None。"""
    headers = {"User-Agent": UA}
    if referer:
        headers["Referer"] = referer
    try:
        r = requests.get(url, headers=headers, timeout=timeout, stream=True)
        if r.status_code != 200:
            r.close()
            return None
        data = r.raw.read(32, decode_content=True)
        r.close()
        return data or b""
    except Exception:
        return None


def _site_ok(base):
    """站点可用 = /squery/search_comic 返回 200 且像 JSON（自动过 gatekeeper）。"""
    try:
        r = _gk_get(base, "/squery/search_comic", params={"q": "x"},
                    headers={"Referer": base + "/search?q=x"}, timeout=(6, 12))
        if r.status_code != 200:
            return False
        return '"data"' in r.text[:200]
    except Exception:
        return False


def resolve_site(force=False):
    """当前可用的站点根（带缓存）。"""
    if FORCE_UPSTREAM:
        return FORCE_UPSTREAM
    now = time.time()
    with _resolve_lock:
        if not force and _resolve_state["site"] and now - _resolve_state["ts"] < RESOLVE_TTL:
            return _resolve_state["site"]
    for base in [UPSTREAM] + [b for b in SITE_CANDIDATES if b != UPSTREAM]:
        if _site_ok(base):
            with _resolve_lock:
                _resolve_state["site"] = base
                _resolve_state["ts"] = time.time()
                _save_resolve_cache()
            return base
    return _resolve_state.get("site") or UPSTREAM


def _img_host_ok(host, sample_url=None):
    """图片主机可用 = 能取到一张真实图片（魔数像图片）。"""
    url = sample_url or (host + "/scomic/__probe__/0/1-x/1.jpg")
    head = _probe_head(url, timeout=8, referer=UPSTREAM + "/")
    if not head:
        return False
    if head[:3] == b"\xff\xd8\xff" or head[:8] == b"\x89PNG\r\n\x1a\n" \
            or head[:4] == b"RIFF" or head[:4] == b"GIF8" or head[:2] == b"BM":
        return True
    return False


def resolve_img_host(sample_url=None, force=False):
    """当前可用的图片 CDN 根（带缓存）。

    sample_url 应是一张真实图片 URL（来自章节页 data-src）：逐个候选主机
    替换 scheme+host，路径保持不变，挑第一个 200 且魔数为图片的主机。
    """
    if FORCE_IMG_HOST:
        return FORCE_IMG_HOST
    now = time.time()
    with _resolve_lock:
        if not force and _resolve_state["img"] and now - _resolve_state["img_ts"] < RESOLVE_TTL:
            return _resolve_state["img"]
    path = ""
    if sample_url:
        from urllib.parse import urlsplit
        parts = urlsplit(sample_url)
        path = parts.path + (("?" + parts.query) if parts.query else "")
    for host in IMG_HOST_CANDIDATES:
        probe_url = (host + path) if path else None
        if _img_host_ok(host, probe_url):
            with _resolve_lock:
                _resolve_state["img"] = host
                _resolve_state["img_ts"] = time.time()
                _save_resolve_cache()
            return host
    return _resolve_state.get("img") or IMG_HOST_CANDIDATES[0]


_load_resolve_cache()


def upstream_json(url, params=None, referer=None):
    import json
    text = upstream_get(url, params=params, referer=referer)
    try:
        return json.loads(text)
    except ValueError as e:
        raise ServiceError(502, "上游返回非 JSON: %s" % e)


def clean_text(html):
    import html as _html
    text = re.sub(r"<[^>]+>", "", html or "")
    return _html.unescape(text).strip()


def parse_meta(html):
    out = {}
    for m in re.finditer(
            r'<meta[^>]+(?:property|name)="(og:[^"]+|description|keywords)"[^>]+content="([^"]*)"',
            html):
        out[m.group(1)] = m.group(2)
    return out


def cover_url(comic_id):
    return "%s/image/cover/%s/cover.jpg" % (public_url(), quote(comic_id, safe=""))


def upstream_cover(comic_id):
    return "%s/cover/%s.jpg" % (COVER_HOST, quote(comic_id, safe=""))


def _truthy(name):
    return request.args.get(name, "0").lower() in ("1", "true", "yes", "on")


def _legacy_lvgl_major():
    # 手表端 UA 形如 bandcomic/...：O65M 与 REDMI WATCH 5 用 LVGL v9，其余 v8
    fields = request.headers.get("User-Agent", "").split("/")
    product = fields[1].strip().upper() if len(fields) > 1 else ""
    return 9 if product == "O65M" or product.startswith("REDMI WATCH 5") else 8


def _to_lvgl(image, version=8):
    """PIL Image → LVGL indexed-8 二进制（v8: 4 字节头 + 256*BGRA 调色板 + 索引，
    v9: 12 字节头 + 调色板 + 索引）。与 bandcomic 手表 imageFile.js 的
    isLvgl8Bin / isLvgl9Bin 校验口径一致：v8 头 cf=10、w/h ≤ 2047；v9 头 magic 0x19。"""
    if image.mode == "RGBA":
        bg = Image.new("RGB", image.size, (255, 255, 255))
        bg.paste(image, mask=image.split()[-1])
        image = bg
    elif image.mode != "RGB":
        image = image.convert("RGB")
    indexed = image.quantize(colors=256)
    w, h = indexed.size
    if not (1 <= w <= 2047 and 1 <= h <= 2047):
        raise ServiceError(413, "LVGL 宽高必须为 1–2047")
    out = io.BytesIO()
    if version == 9:
        out.write(struct.pack("<BBHHHHH", 0x19, 10, 0, w, h, w, 0))
    else:
        out.write(struct.pack("<I", 10 | (w << 10) | (h << 21)))
    pal = indexed.getpalette() or []
    for i in range(256):
        r, g, b = (pal[i * 3], pal[i * 3 + 1], pal[i * 3 + 2]) if i * 3 + 2 < len(pal) else (0, 0, 0)
        out.write(bytes((b, g, r, 255)))
    out.write(indexed.tobytes())
    return out.getvalue()


def render_page_image(data, filename_base="page"):
    """正文图片统一出口：缩放 → LVGL / PNG / JPEG。

    参数（bandcomic 协议）：width/w（默认 600，上限 2047）、quality/q（默认 50）、
    ifLVGL + lvgl=8|9、ifPNG。不带任何参数时按原样返回（保持 App 大图预览质量）。
    """
    wants_lvgl = _truthy("ifLVGL")
    wants_png = _truthy("ifPNG")
    raw_width = request.args.get("width") or request.args.get("w")
    raw_quality = request.args.get("quality") or request.args.get("q")
    if not (wants_lvgl or wants_png or raw_width or raw_quality):
        return Response(data, mimetype=sniff_image_type(data), headers={"Cache-Control": "public, max-age=%d" % CACHE_TTL})
    if Image is None:
        raise ServiceError(500, "服务端缺少 Pillow，无法按参数缩放")
    width = int(raw_width) if (raw_width and raw_width.isdecimal()) else 600
    quality = int(raw_quality) if (raw_quality and raw_quality.isdecimal()) else 50
    width = max(1, min(2047, width))
    quality = max(1, min(100, quality))
    raw_lvgl = request.args.get("lvgl")
    if raw_lvgl is None:
        lvgl_major = _legacy_lvgl_major()
    elif raw_lvgl in ("8", "9"):
        lvgl_major = int(raw_lvgl)
    else:
        raise ServiceError(400, "lvgl 必须为 8 或 9")
    with Image.open(io.BytesIO(data)) as im:
        ow, oh = im.size
        cap = 2047 if wants_lvgl else 2047
        ratio = min(1, width / float(ow), cap / float(oh))
        if ratio < 1:
            im = im.resize((max(1, int(ow * ratio)), max(1, int(oh * ratio))), Image.Resampling.LANCZOS)
        if wants_lvgl:
            body = _to_lvgl(im, lvgl_major)
            return Response(body, mimetype="application/octet-stream",
                            headers={"Cache-Control": "public, max-age=%d" % CACHE_TTL,
                                     "Content-Type": "application/octet-stream"})
        buf = io.BytesIO()
        if wants_png:
            im.convert("RGB").save(buf, "PNG", compress_level=9)
            return Response(buf.getvalue(), mimetype="image/png",
                            headers={"Cache-Control": "public, max-age=%d" % CACHE_TTL})
        im.convert("RGB").save(buf, "JPEG", quality=quality, optimize=True)
        return Response(buf.getvalue(), mimetype="image/jpeg",
                        headers={"Cache-Control": "public, max-age=%d" % CACHE_TTL})


def sniff_image_type(data, url=""):
    """按文件魔数判断图片类型。

    bzcdn 的直链虽然以 .jpg 结尾，实测返回的是 WebP（RIFF/WEBP），
    若不按魔数判断，App 侧 Coil / 手表端解码会因 MIME 不符而失败。
    """
    if not data:
        return "application/octet-stream"
    head = data[:12]
    if head[:4] == b"\xff\xd8\xff\xf4" or head[:3] == b"\xff\xd8\xff":
        return "image/jpeg"
    if head[:8] == b"\x89PNG\r\n\x1a\n":
        return "image/png"
    if head[:4] == b"GIF8":
        return "image/gif"
    if head[:4] == b"RIFF" and head[8:12] == b"WEBP":
        return "image/webp"
    if head[:2] == b"BM":
        return "image/bmp"
    low = (url or "").lower()
    if low.endswith(".png"):
        return "image/png"
    if low.endswith(".webp"):
        return "image/webp"
    return "image/jpeg"


# 2026-12-28：图片主机从 s*.bzcdn.net 换成了 static-tw.baozimh.com（同 /scomic/ 路径）。
# 所以不再写死域名，只认「任意 https 主机 + /scomic/ 路径」的 data-src。
CHAPTER_INDEX = re.compile(r'data-src="(https://[a-z0-9.-]+/[^"]*scomic/[^"]+)"')


def chapter_index(section, index):
    # 上游 section 字段：无分卷时返回字符串 "_"（不是空串！）。
    # 章节 URL 里对应的是 "0_<index>"：实测 /0_1.html 有图，/__1.html 无图。
    sec = (section or "").strip()
    if sec in ("", "_", "-", "0"):
        sec = "0"
    return "%s_%d" % (sec, index)


# ------------------------------------------------------------------ search
def do_search(keyword):
    base = resolve_site()
    data = upstream_json(base + "/squery/search_comic",
                         params={"q": keyword},
                         referer=base + "/search?q=" + quote(keyword, safe=""))
    items = data.get("data") or []
    return [x for x in items if isinstance(x, dict) and x.get("comic_id")]


@app.get("/search/<path:value>")
@app.get("/search/<path:value>/<int:page>")
def search(value, page=1):
    keyword = unquote(value or "").strip()
    if not keyword:
        raise ServiceError(400, "关键词不能为空")
    if page < 1:
        raise ServiceError(400, "页码从 1 开始")

    raw = cached("search:" + keyword, CACHE_TTL, lambda: do_search(keyword))
    start = (page - 1) * PAGE_SIZE
    chunk = raw[start:start + PAGE_SIZE]

    results = []
    for it in chunk:
        cid = str(it["comic_id"])
        results.append({
            "comic_id": cid,
            "title": (it.get("name") or "").strip() or cid,
            "cover_url": cover_url(cid),
            "pages": 0,
            "author": (it.get("author") or "").strip(),
            "description": (it.get("description") or "").strip(),
        })
    return jsonify(page=page, has_more=(start + PAGE_SIZE) < len(raw), results=results)


# ------------------------------------------------------------------ detail
def fetch_chapters(comic_id):
    base = resolve_site()
    data = upstream_json(base + "/squery/comic_chapters",
                         params={"comic_id": comic_id},
                         referer=base + "/comic/" + comic_id)
    out = []
    serial = 0
    for sec in data.get("data") or []:
        section = (sec.get("section") or "").strip()
        # 上游章节页 URL 是 <section>_<index>.html，index 从 0 起：
        # 实测 /0_0.html = 第 1 话（标题「1.姐姐1」），/0_1.html = 第 2 话。
        # 原来用 start=1，整体错位一话，最后一话拼出 0_830.html → 404（日志实锤）。
        for idx, pair in enumerate(sec.get("chapters") or [], start=0):
            if not isinstance(pair, (list, tuple)) or not pair:
                continue
            try:
                page_count = int(pair[1]) if len(pair) > 1 else 0
            except (TypeError, ValueError):
                page_count = 0
            serial += 1
            out.append({
                "num": serial,
                "title": clean_text(str(pair[0])),
                "page_count": page_count,
                "section": section,
                "index": idx,
            })
    return out


def fetch_detail(comic_id):
    html = upstream_get(resolve_site() + "/comic/" + quote(comic_id, safe=""))
    meta = parse_meta(html)
    chapters = fetch_chapters(comic_id)

    name = meta.get("og:novel:book_name") or meta.get("og:title") or comic_id
    name = name.replace("漫画 - 包子漫画", "").replace(" - 包子漫画", "").strip() or comic_id
    tags = [t.strip() for t in re.split(r"[,，]", meta.get("og:novel:category") or "") if t.strip()]
    cover = (meta.get("og:image") or "").replace("&amp;", "&")

    return {
        "item_id": comic_id,
        "name": name,
        "cover": cover_url(comic_id),
        "upstream_cover": cover,
        "page_count": 0,
        "views": "",
        "tags": tags,
        # 不要 max(1, ...)：上游 comic_chapters 对部分漫画返回空数组
        # （例：yirenzhixiayirenzhixiayuanzhumanhua-michengzi 只有 chapters_tips 提示），
        # 兜成 1 会让 App 凭空多出一个「第 1 话」，点进去必然 404。
        "total_chapters": len(chapters),
        "author": clean_text(meta.get("og:novel:author") or ""),
        "description": clean_text(meta.get("description") or meta.get("og:description") or ""),
        "status": clean_text(meta.get("og:novel:status") or ""),
        "region": "中国",
        "language": "zh",
        "update_time": clean_text(meta.get("og:novel:latest_chapter_name") or ""),
        "chapters": chapters,
    }


@app.get("/comic/<path:comic_id>")
def comic_info(comic_id):
    cid = unquote(comic_id or "").strip()
    if not cid:
        raise ServiceError(400, "无效的漫画 ID")
    d = cached("detail:" + cid, CACHE_TTL, lambda: fetch_detail(cid))
    payload = dict(d)
    payload.pop("upstream_cover", None)
    return jsonify(payload)


# ------------------------------------------------------------------ chapters
def _rewrite_img_hosts(urls):
    """把图片 URL 的 host 换成当前可用的图片 CDN。

    上游页面里写的是 s2.bzcdn.net，但该主机 2026-12-28 已经 TLS 断连；
    同样的 /scomic/ 路径在 static-tw.baozimh.com 能取到图。
    用第一张真实 URL 探一次，然后把所有 URL 都改到那个主机上。
    """
    if not urls:
        return urls
    from urllib.parse import urlsplit, urlunsplit
    host = resolve_img_host(sample_url=urls[0]).rstrip("/")
    parts = urlsplit(host)
    out = []
    for u in urls:
        p = urlsplit(u)
        out.append(urlunsplit((parts.scheme or "https", parts.netloc, p.path, p.query, "")))
    return out


def chapter_page_urls(comic_id, section, index):
    base = resolve_site()
    url = "%s/comic/chapter/%s/%s.html" % (base, quote(comic_id, safe=""),
                                           chapter_index(section, index))
    html = upstream_get(url, referer=base + "/comic/" + quote(comic_id, safe=""))
    urls = [u.replace("&amp;", "&") for u in CHAPTER_INDEX.findall(html)]
    urls = [u for u in urls if "/scomic/" in u]
    # 章节页会顺带带上别的漫画的图（实测 /0_829.html 只给了一张
    # meishaonianbangjiashijian-aojianyixi2 的图，还只是「可能引起不适」占位图）。
    # 图片路径里必带 comic_id，按它过滤，避免把别人的图当成这一话的内容。
    # 优先挑本章的图；但**不能为此丢图**。
    # 实测最新话 /0_829.html：整页只嵌一张 data-src，路径却挂在
    # /scomic/meishaonianbangjiashijian-aojianyixi2/...（上游 CDN 目录串了），
    # 而 alt 写的是「一人之下 - 789 互生 - 1」——就是这一话第 1 页。
    # 网页版把它藏在「该图片有可能会引起不适」遮罩下，点 handleShowImg() 就能看。
    # 所以这里只做「优先」不做「必要」：own 为空时回退全部，否则这一话会被误判无图。
    own = [u for u in urls if ("/scomic/%s/" % comic_id) in u]
    return _rewrite_img_hosts(own or urls)


def resolve_chapter(comic_id, chapter):
    detail = cached("detail:" + comic_id, CACHE_TTL, lambda: fetch_detail(comic_id))
    chapters = detail.get("chapters") or []
    if not chapters:
        raise ServiceError(404, "该漫画没有可读章节")
    if chapter < 1 or chapter > len(chapters):
        raise ServiceError(404, "章节超出范围 (1~%d)" % len(chapters))
    return chapters[chapter - 1]


def _pages(comic_id, ch):
    sec = (ch.get("section") or "").strip()
    if sec in ("", "_", "-", "0"):
        sec = "0"
    return cached("pages:%s:%s:%d" % (comic_id, sec, ch["index"]),
                  CACHE_TTL,
                  lambda: chapter_page_urls(comic_id, sec, ch["index"]))


@app.get("/photo/<path:comic_id>/chapter/<int:chapter_no>")
def chapter_images(comic_id, chapter_no):
    cid = unquote(comic_id or "").strip()
    if not cid:
        raise ServiceError(400, "无效的漫画 ID")
    ch = resolve_chapter(cid, chapter_no)
    urls = _pages(cid, ch)
    if not urls:
        # 上游只给占位页（实测最新话 /0_829.html 只有一张别的漫画的不适提示图）
        raise ServiceError(502, "上游这一话没有可显示的图片（只返回占位/提示页）")
    api = public_url()
    return jsonify(
        title=ch["title"],
        images=[{"url": "%s/photo/%s/chapter/%d/%d.jpg" % (api, quote(cid, safe=""), chapter_no, i)}
                for i in range(1, len(urls) + 1)],
        page_count=len(urls),
    )


@app.get("/photo/<path:comic_id>/chapter/<int:chapter_no>/<path:page>")
def chapter_page_image(comic_id, chapter_no, page):
    cid = unquote(comic_id or "").strip()
    m = re.match(r"^(\d+)", page or "")
    if not cid or not m:
        raise ServiceError(400, "无效的页参数")
    page_no = int(m.group(1))
    ch = resolve_chapter(cid, chapter_no)
    urls = _pages(cid, ch)
    if page_no < 1 or page_no > len(urls):
        raise ServiceError(404, "页超出范围")
    url = urls[page_no - 1]
    data = upstream_get(url,
                        referer="%s/comic/chapter/%s/%s.html" % (
                            resolve_site(), quote(cid, safe=""), chapter_index(ch["section"], ch["index"])),
                        binary=True)
    # 走统一图片出口：手表带 ifLVGL 时要 LVGL 二进制（否则 WebP 直接返给手表会
    # 报 "图片格式与当前手表不相容"）；App 不带参数则原样返回大图。
    return render_page_image(data)


# ------------------------------------------------------------------ cover
@app.get("/image/cover/<path:comic_id>/<path:filename>")
def cover_image(comic_id, filename):
    cid = unquote(comic_id or "").strip()
    if not cid:
        raise ServiceError(400, "无效的漫画 ID")
    width = request.args.get("width") or request.args.get("w")
    height = request.args.get("height") or request.args.get("h")
    quality = request.args.get("quality") or request.args.get("q") or "100"
    if_png = (request.args.get("ifPNG") or request.args.get("ifPng") or "").lower() in ("1", "true", "yes")

    params = {}
    if width:
        params["w"] = width
    if height:
        params["h"] = height
    params["q"] = quality
    data = upstream_get(upstream_cover(cid), params=params, binary=True)
    return Response(data, mimetype=sniff_image_type(data, upstream_cover(cid)),
                    headers={"Cache-Control": "public, max-age=%d" % CACHE_TTL})


# ------------------------------------------------------------------ meta
@app.get("/")
@app.get("/health")
def health():
    return jsonify(status="ok", source=APP_NAME)


@app.get("/config")
@app.get("/config/")
def config():
    return jsonify({
        APP_NAME: {
            "name": SOURCE_NAME,
            "apiUrl": public_url(),
            "detailPath": "/comic/<id>",
            "photoPath": "/photo/<id>/chapter/<chapter>",
            "searchPath": "/search/<text>/<page>",
            "type": "bzmanga",
            "idType": "slug",
            "lvgl": True,
        }
    })


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=int(os.environ.get("PORT", "8080")), threaded=True)
