# MangaHost 源聚合器（Aggregator）
#
# 一个进程里同时托管所有可用的 bandcomic 子源，对客户端暴露**同一套规范接口**：
#
#   GET /config                        -> 把所有子源的 /config 合成一个（键名加前缀）
#   GET /health                        -> {status, sources:[{key,name,ok}]}
#   GET /s/<key>/<子源原路径>            -> 透传到子源（URL 重写到聚合器前缀）
#   GET /_status                       -> 各子源健康快照（启动/失败原因）
#   POST /_reload                      -> 重新探测子源（可选密钥 AGG_TOKEN）
#
# 设计要点：
# 1. **子源代码零改动**：每个子源仍在自己的目录里跑 Flask，聚合器用 HTTP 反向代理 + JSON
#    URL 重写。子源里任何 `http://host/photo/...`、`/image/...` 都会被改写成
#    `<PUBLIC_URL>/s/<key>/...`，客户端因此不需要知道子源端口。
# 2. **可用性优先**：启动时逐个探测 `/config`（超时 12s），失败的子源自动下线并在
#    `/_status` 里给出原因；不会拖垮整体。
# 3. **子源端口**：从 BASE_PORT 起顺延分配，只监听 127.0.0.1。
# 4. **健壮性**：单源崩溃自动重启（最多 3 次）；透传失败返回 502 并带 key。

import json
import os
import re
import subprocess
import sys
import tempfile
import threading
import time
from urllib.parse import quote, unquote, urlsplit

import requests
from flask import Flask, Response, jsonify, request

app = Flask(__name__)
app.debug = False
try:
    app.json.ensure_ascii = False
except Exception:
    pass

HERE = os.path.dirname(os.path.abspath(__file__))
SOURCES_DIR = os.path.join(HERE, "sources") if os.path.isdir(os.path.join(HERE, "sources")) \
    else os.path.join(os.path.dirname(HERE), "sources")
BASE_PORT = int(os.environ.get("AGG_BASE_PORT", "9400"))
# 2026-12-31：默认 12s 太短。阿里云 1.8G 内存 + load 3.6 时，6 个子源并行 import
# flask/jmcomic 要 15~30s，12s 全部超时 → 6 个源全灭、/config 空表、/s/<key> 全 502，
# 而且没有任何重试机制（只有手动 /_reload 或重启）。改成 40s + 后台重试。
PROBE_TIMEOUT = float(os.environ.get("AGG_PROBE_TIMEOUT", "40"))
# 子源启动失败后多久重试（秒）；0 = 不重试
RETRY_INTERVAL = float(os.environ.get("AGG_RETRY_INTERVAL", "60"))
# 存活巡检间隔（秒）：已就绪的子源若进程死了也按这个周期重置。
WATCH_INTERVAL = float(os.environ.get("AGG_WATCH_INTERVAL", "30"))
# 聚合器→子源的读超时。原来是 40s：JM 图床在阿里云很慢（30s 只下 4KB），
# 子源自己还在等上游，聚合器先超时就会把 502 "透传失败 Read timed out" 丢给客户端。
PROXY_READ_TIMEOUT = float(os.environ.get("AGG_PROXY_READ_TIMEOUT", "90"))
AGG_TOKEN = os.environ.get("AGG_TOKEN", "")
CATALOG_PATH = os.environ.get("AGG_CATALOG", os.path.join(os.path.dirname(HERE), "catalog.json"))
PY_EXE = os.environ.get("PY_EXE", sys.executable)

# 状态：key -> dict
_state = {}
_state_lock = threading.Lock()

# 启动门：boot() 把全部子源都探测完之后才置 done=True。
#
# 为什么必须有：Flask 一 app.run() 就开始接请求，而子源是 boot() 在后台线程里
# 逐个 spawn + 等 /config 的（实测 5 个子源要 10 秒左右）。这期间 App 的
# awaitReady("/") 看到 / 的 404 就当「已就绪」，接着读 /config 得到 {}，
# MangaScreen 于是落到「还没有运行中的漫画源」且不再重试。
# 有门之后：未就绪时 /config 会等到就绪（最多 40s），不再返回空表。
_booting = {"done": False}


def log(msg):
    print("[agg] " + msg, flush=True)


def public_base():
    if os.environ.get("PUBLIC_URL"):
        return os.environ["PUBLIC_URL"].rstrip("/")
    host = (request.headers.get("X-Forwarded-Host") or request.headers.get("Host")
            or request.host).split(",")[0].strip()
    proto = (request.headers.get("X-Forwarded-Proto") or request.scheme).split(",")[0].strip()
    return "%s://%s" % (proto, host)


def load_catalog():
    """catalog.json：声明要聚合哪些子源（可在 GitHub / 阿里云上热更新）。"""
    try:
        with open(CATALOG_PATH, "r", encoding="utf-8") as f:
            data = json.load(f)
    except Exception as e:
        log("catalog 读取失败(%s)，回退为目录扫描" % e)
        data = None
    if data:
        return data
    return {"sources": [], "autoScan": True}


def scan_sources():
    """目录扫描兜底：sources/<key>/cloud-functions/backend.py 存在即为候选。"""
    found = []
    if not os.path.isdir(SOURCES_DIR):
        return found
    for name in sorted(os.listdir(SOURCES_DIR)):
        d = os.path.join(SOURCES_DIR, name, "cloud-functions", "backend.py")
        if os.path.isfile(d):
            found.append({"key": name, "name": name, "dir": os.path.join(SOURCES_DIR, name)})
    return found


def open_log(key):
    """子源日志句柄。

    原来直接 open(HERE/logs/<key>.log)：一旦这个目录是「别的 uid 建的残留」
    （Android 上终端 root 跑过一次就会这样），open 抛 PermissionError，
    整个 spawn 直接失败 → 所有子源起不来（日志：启动失败: [Errno 13] ... logs/bilibili.log）。
    这里逐级降级：仓库 logs → 系统临时目录 → DEVNULL，绝不让日志拖死子源。
    """
    for base in (os.path.join(HERE, "logs"),
                 os.path.join(tempfile.gettempdir(), "mangahost-agg-logs")):
        try:
            os.makedirs(base, exist_ok=True)
            return open(os.path.join(base, key + ".log"), "a", encoding="utf-8")
        except Exception:
            continue
    return subprocess.DEVNULL


def spawn(key, directory, port):
    """启动一个子源（与 App 内置 Python 相同的启动方式）。"""
    boot = (
        "import os,sys;d=os.environ['REPO_DIR'];"
        "sys.path.insert(0,d);sys.path.insert(0,os.path.join(d,'cloud-functions'));"
        "os.chdir(d);from backend import app;"
        "app.run(host='127.0.0.1',port=int(os.environ['PORT']),threaded=True,use_reloader=False)"
    )
    env = dict(os.environ)
    env.update({
        "REPO_DIR": directory,
        "PORT": str(port),
        "PYTHONDONTWRITEBYTECODE": "1",
        "PYTHONUNBUFFERED": "1",
        # 子源固定返回 127.0.0.1:<port> 形式的绝对 URL，由 rewrite_urls 统一改写成
        # <客户端实际看到的基址>/s/<key>/ —— 这样无论通过本机 / 局域网 / 隧道访问都正确。
        "PUBLIC_URL": "http://127.0.0.1:%d" % port,
    })
    p = subprocess.Popen([PY_EXE, "-c", boot], env=env,
                         stdout=open_log(key), stderr=subprocess.STDOUT)
    return p


def wait_config(port, timeout=PROBE_TIMEOUT):
    """等子源 /config 就绪，返回 config dict 或 None。"""
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            r = requests.get("http://127.0.0.1:%d/config" % port, timeout=3)
            if r.status_code == 200:
                return r.json()
        except Exception:
            pass
        time.sleep(0.5)
    return None


def start_all():
    catalog = load_catalog()
    entries = []
    for s in catalog.get("sources") or []:
        key = (s.get("key") or "").strip().lower()
        if not key:
            continue
        d = s.get("dir") or os.path.join(SOURCES_DIR, key)
        entries.append({"key": key, "name": s.get("name") or key, "dir": d,
                        "enabled": s.get("enabled", True)})
    if catalog.get("autoScan") or not entries:
        known = {e["key"] for e in entries}
        for c in scan_sources():
            if c["key"] not in known:
                entries.append(dict(c, enabled=True))

    # 先把端口和占位记录一次性排好，再并行启动：
    # 原来是 for 循环里 spawn 一个就 wait_config 一个（串行），5 个子源要等
    # 约 10 秒，这段时间 /config 是空的 → App 判「没有漫画源」。
    # 并行之后是 max(单个源启动时间) ≈ 2~5 秒，而且有启动门兜底。
    todo = []
    port = BASE_PORT
    for e in entries:
        key = e["key"]
        rec = {"key": key, "name": e["name"], "port": port, "ok": False,
               "error": "", "config": None, "proc": None, "restarts": 0,
               # 记住目录/开关：后台重试线程要靠这两个字段重启失败的子源
               "dir": e["dir"], "enabled": e.get("enabled", True)}
        with _state_lock:
            _state[key] = rec
        todo.append((e, rec))
        port += 1

    threads = []
    for e, rec in todo:
        t = threading.Thread(target=_start_one, args=(rec,), daemon=True)
        t.start()
        threads.append(t)
    for t in threads:
        t.join(timeout=PROBE_TIMEOUT + 10)


def _start_one(rec):
    """启动（或重启）一个子源；结果写回 rec。供 start_all 与后台重试共用。"""
    key, d, p = rec["key"], rec.get("dir"), rec["port"]
    if not d or not os.path.isdir(d):
        rec["error"] = "目录不存在: %s" % d
        log("%s 跳过（%s）" % (key, rec["error"]))
        return
    if not rec.get("enabled", True):
        rec["error"] = "catalog 中 disabled"
        return
    old = rec.get("proc")
    if old is not None:
        try:
            old.terminate()
            old.wait(timeout=5)
        except Exception:
            pass
        rec["proc"] = None
    try:
        rec["proc"] = spawn(key, d, p)
    except Exception as ex:
        rec["error"] = "启动失败: %s" % ex
        log("%s %s" % (key, rec["error"]))
        return
    cfg = wait_config(p)
    if cfg is None:
        rec["ok"] = False
        rec["error"] = "启动后 /config 未就绪（超时 %ss）" % PROBE_TIMEOUT
        log("%s 不可用：%s" % (key, rec["error"]))
        try:
            rec["proc"].terminate()
        except Exception:
            pass
        rec["proc"] = None
    else:
        rec["ok"] = True
        rec["config"] = cfg
        rec["error"] = ""
        log("%s 就绪 @%d" % (key, p))


def _watchdog():
    """后台自愈线程：失败的子源周期性重试；活着的子源进程死了也拉起来。

    2026-12-31：阿里云 1.8G 内存、load 3.6 时，6 个子源并行启动 12s 都超时，
    start_all 直接 terminate 掉就再无重试 → /config 空表、/s/<key> 永远 502，
    只能人工 systemctl restart。有这条线程后最差等一个周期就自愈。
    """
    interval = RETRY_INTERVAL if RETRY_INTERVAL > 0 else WATCH_INTERVAL
    if interval <= 0:
        return
    while True:
        time.sleep(interval)
        try:
            with _state_lock:
                recs = [dict(r) for r in _state.values()]
            for snap in recs:
                key = snap["key"]
                with _state_lock:
                    rec = _state.get(key)
                if rec is None:
                    continue
                if not rec.get("enabled", True):
                    continue
                if rec.get("ok"):
                    # 已就绪：只检查进程是否还活着（被 OOM killer 干掉等）
                    proc = rec.get("proc")
                    if proc is not None and proc.poll() is None:
                        continue
                    log("%s 进程已退出，重启" % key)
                    rec["ok"] = False
                    rec["error"] = "进程已退出，正在重启"
                # 失败/宕了：重试
                rec["restarts"] = rec.get("restarts", 0) + 1
                if rec["restarts"] > int(os.environ.get("AGG_MAX_RESTARTS", "50")):
                    continue
                log("%s 重试启动（第 %d 次）" % (key, rec["restarts"]))
                t = threading.Thread(target=_start_one, args=(rec,), daemon=True)
                t.start()
        except Exception as e:
            log("watchdog 异常：%s" % e)


# --------------------------------------------------------------- 路由
def _wait_boot(timeout=3.0):
    """等启动门打开；返回 True 表示就绪。

    最多等 timeout 秒（短）：App 侧 awaitReady 探 /config 只认 200，会自己循环。
    等太久会把 Flask 的线程池占住（探针断开后服务端线程还在睡）。
    """
    if _booting["done"]:
        return True
    deadline = time.time() + timeout
    while time.time() < deadline:
        if _booting["done"]:
            return True
        time.sleep(0.2)
    return _booting["done"]


@app.get("/_status")
def status():
    with _state_lock:
        items = [{"key": r["key"], "name": r["name"], "port": r["port"],
                  "ok": r["ok"], "error": r["error"],
                  "sources": list((r["config"] or {}).keys()) if r["ok"] else []}
                 for r in _state.values()]
    return jsonify(count=len(items), ok=sum(1 for i in items if i["ok"]), sources=items)


def _auth_reload():
    if not AGG_TOKEN:
        return True
    return request.headers.get("X-Agg-Token") == AGG_TOKEN or \
        request.args.get("token") == AGG_TOKEN


@app.post("/_reload")
def reload_sources():
    if not _auth_reload():
        return jsonify(code=403, message="token 无效"), 403
    _booting["done"] = False
    with _state_lock:
        for r in _state.values():
            p = r.get("proc")
            if p:
                try:
                    p.terminate()
                except Exception:
                    pass
        _state.clear()
    try:
        start_all()
    finally:
        _booting["done"] = True
    return status()


@app.get("/health")
def health():
    if not _wait_boot():
        return jsonify(status="booting", aggregator="mangahost-sources", ok=0, total=0), 503
    with _state_lock:
        ok = sum(1 for r in _state.values() if r["ok"])
        total = len(_state)
    return jsonify(status="ok", aggregator="mangahost-sources", ok=ok, total=total)


@app.get("/config")
@app.get("/config/")
def config():
    """把所有子源 /config 合成一份：键名 <key>-<原名>，路径加 /s/<key> 前缀。"""
    # 子源还没起完 → 等（不是回空表，空表会让 App 直接判「没有漫画源」）
    if not _wait_boot():
        return jsonify(code=503, message="聚合器正在启动子源"), 503
    base = public_base()
    out = {}
    with _state_lock:
        recs = [dict(r) for r in _state.values() if r["ok"]]
    for rec in recs:
        key = rec["key"]
        for src_key, src in (rec["config"] or {}).items():
            if not isinstance(src, dict):
                continue
            s = dict(src)
            # 子源自己返回的 apiUrl 指向 127.0.0.1:port，这里改写成聚合器前缀，
            # 客户端后续才会把 /comic、/photo 加到这个前缀上。
            s["apiUrl"] = "%s/s/%s" % (base, key)
            for fld in ("detailPath", "photoPath", "searchPath"):
                p = s.get(fld) or ""
                if p and not p.startswith("/"):
                    p = "/" + p
                s[fld] = p
            s["aggSource"] = key
            s["name"] = "%s" % (s.get("name") or src_key)
            out["%s-%s" % (key, src_key)] = s
    return jsonify(out)


def _proxy(key, rest, stream=False):
    with _state_lock:
        rec = _state.get(key)
        rec = dict(rec) if rec else None
    if not rec or not rec["ok"]:
        return jsonify(code=502, message="子源不可用: %s" % key), 502
    url = "http://127.0.0.1:%d/%s" % (rec["port"], rest.lstrip("/"))
    if request.query_string:
        url += "?" + request.query_string.decode("utf-8", "ignore")
    try:
        r = requests.request(request.method, url,
                             data=request.get_data() if request.method != "GET" else None,
                             headers={"Accept": request.headers.get("Accept", "*/*")},
                             timeout=(6, PROXY_READ_TIMEOUT), stream=stream)
    except Exception as e:
        return jsonify(code=502, message="透传失败(%s): %s" % (key, e)), 502

    ctype = r.headers.get("Content-Type", "")
    if "application/json" in ctype:
        try:
            data = r.json()
        except Exception:
            return Response(r.content, status=r.status_code, mimetype="application/json")
        data = rewrite_urls(data, key)
        return Response(json.dumps(data, ensure_ascii=False),
                        status=r.status_code, mimetype="application/json")
    if ctype.startswith("image/"):
        return Response(r.content, status=r.status_code, mimetype=ctype,
                        headers={"Cache-Control": r.headers.get("Cache-Control", "public, max-age=3600")})
    return Response(r.content, status=r.status_code, mimetype=ctype or None)


def rewrite_urls(obj, key):
    """把子源里出现的 http://127.0.0.1:<port>/ 改写成 <base>/s/<key>/。"""
    with _state_lock:
        rec = _state.get(key)
        port = rec["port"] if rec else None
    if port is None:
        return obj
    base = public_base()
    pat = re.compile(r"http://(?:127\.0\.0\.1|localhost):%d/" % port)

    def walk(node):
        if isinstance(node, dict):
            return {k: walk(v) for k, v in node.items()}
        if isinstance(node, list):
            return [walk(v) for v in node]
        if isinstance(node, str):
            return pat.sub("%s/s/%s/" % (base, key), node)
        return node
    return walk(obj)


@app.get("/s/<key>/<path:rest>", provide_automatic_options=False)
@app.route("/s/<key>/<path:rest>", methods=["POST", "PUT", "DELETE"])
def proxy(key, rest):
    return _proxy(key, rest)


# --------------------------------------------------------------- 启动
def boot():
    try:
        os.makedirs(os.path.join(HERE, "logs"), exist_ok=True)
    except Exception as e:
        log("logs 目录不可用（%s），子源日志改用临时目录" % e)
    log("聚合器启动，sources=%s base_port=%d" % (SOURCES_DIR, BASE_PORT))
    try:
        start_all()
    finally:
        # 无论成败都要开门，否则 /config 会一直等到超时
        _booting["done"] = True
    with _state_lock:
        ok = [r["key"] for r in _state.values() if r["ok"]]
    log("可用子源：%s" % ", ".join(ok) if ok else "无")
    threading.Thread(target=_watchdog, daemon=True).start()
    log("看门狗已启动：间隔 %ss，最多重试 %s 次" % (
        RETRY_INTERVAL or WATCH_INTERVAL, os.environ.get("AGG_MAX_RESTARTS", "50")))


if __name__ == "__main__":
    import atexit

    def _bye():
        with _state_lock:
            for r in _state.values():
                p = r.get("proc")
                if p:
                    try:
                        p.terminate()
                    except Exception:
                        pass

    atexit.register(_bye)
    t = threading.Thread(target=boot, daemon=True)
    t.start()
    app.run(host=os.environ.get("HOST", "0.0.0.0"),
            port=int(os.environ.get("PORT", "9401")), threaded=True)
