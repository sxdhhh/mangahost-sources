"""MangaDex business core, shared by all three deployment targets."""
import os
import re
from urllib.parse import quote

import requests
from flask import jsonify, request
from performance import (create_app, ServiceError, public_url, memoized, store,
                         identity, session, download, serve, remaining)
from i18n import request_locale, tr, to_hant

app = create_app(__name__)
MANGADEX_API = "https://api.mangadex.org"
MANGADEX_UPLOADS = "https://uploads.mangadex.org"
API_UA = "bandcomic-mangadex-source/2.0"
UUID_RE = re.compile(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}", re.I)
RATINGS = ["safe", "suggestive", "erotica", "pornographic"]
TAG_ZH = dict(zip(
    "action|adventure|boys' love|comedy|crime|drama|fantasy|girls' love|historical|horror|isekai|magical girls|mecha|medical|mystery|philosophical|psychological|romance|sci-fi|slice of life|sports|superhero|thriller|tragedy|wuxia|aliens|animals|cooking|crossdressing|delinquents|demons|genderswap|ghosts|gyaru|harem|incest|loli|mafia|magic|mahjong|martial arts|military|monster girls|monsters|music|ninja|office workers|police|post-apocalyptic|reincarnation|reverse harem|samurai|school life|shota|supernatural|survival|time travel|traditional games|vampires|video games|villainess|virtual reality|zombies|4-koma|adaptation|anthology|award winning|doujinshi|fan colored|full color|long strip|official colored|oneshot|self-published|web comic|gore|sexual violence".split("|"),
    "动作|冒险|耽美|喜剧|犯罪|剧情|奇幻|百合|历史|恐怖|异世界|魔法少女|机甲|医疗|悬疑|哲学|心理|恋爱|科幻|日常|运动|超级英雄|惊悚|悲剧|武侠|外星人|动物|料理|变装|不良少年|恶魔|性转换|幽灵|辣妹|后宫|乱伦|萝莉|黑手党|魔法|麻将|武术|军事|魔物娘|怪物|音乐|忍者|上班族|警察|后启示录|转生|逆后宫|武士|校园|正太|超自然|生存|时间旅行|传统游戏|吸血鬼|电子游戏|恶役千金|虚拟现实|丧尸|四格漫画|改编|选集|获奖作品|同人志|粉丝上色|全彩|条漫|官方全彩|单篇|自出版|网络漫画|血腥|性暴力".split("|")))
TAG_HANT = {key: to_hant(value) for key, value in TAG_ZH.items()}


def valid_uuid(value):
    if not UUID_RE.fullmatch(value or ""):
        raise ServiceError(400, tr("invalid_uuid"))


def languages_for_locale(locale):
    if locale == "zh-Hant":
        return ["zh-hk", "zh", "en"]
    if locale == "zh-Hans":
        return ["zh", "zh-hk", "en"]
    return ["en"]


def pick_title(attrs, locale):
    titles = [attrs.get("title") or {}] + (attrs.get("altTitles") or [])
    if locale == "zh-Hant":
        preferred = ["zh-hk", "zh-tw", "zh", "en", "ja-ro"]
    elif locale == "zh-Hans":
        preferred = ["zh", "zh-hk", "zh-tw", "en", "ja-ro"]
    else:
        preferred = ["en", "ja-ro"]
    for lang in preferred:
        for title in titles:
            if title.get(lang):
                return title[lang]
    return next((value for title in titles for value in title.values() if value), "untitled")


def rating_params():
    return [("contentRating[]", rating) for rating in RATINGS]


def md_get(path, params=None):
    at_home = path.startswith("/at-home/")
    store.rate("athome" if at_home else "api", float(os.environ.get(
        "ATHOME_INTERVAL_SECONDS" if at_home else "API_INTERVAL_SECONDS", "2" if at_home else "0.25")))
    try:
        with session().get(MANGADEX_API + path, params=params, headers={"User-Agent": API_UA},
                           timeout=(min(3, remaining()), min(4, remaining()))) as response:
            if response.status_code != 200:
                raise ServiceError(response.status_code if response.status_code in (404, 429) else 502,
                                   tr("manga_upstream", status=response.status_code), response.headers.get("Retry-After"))
            return response.json()
    except (requests.RequestException, ValueError) as e:
        raise ServiceError(502, tr("manga_network")) from e


@memoized("manga", 3600)
def get_manga(manga_id):
    return md_get(f"/manga/{manga_id}", [("includes[]", "cover_art")]).get("data") or {}


@memoized("stats", 3600)
def get_statistics(manga_id):
    return (md_get(f"/statistics/manga/{manga_id}").get("statistics") or {}).get(manga_id) or {}


@memoized("search", 60)
def search_manga(text, page, lang):
    return md_get("/manga", [("title", text), ("limit", "10"), ("offset", str((page-1)*10)),
        ("hasAvailableChapters", "true"), ("order[relevance]", "desc"), ("includes[]", "cover_art")]
        + rating_params() + [("availableTranslatedLanguage[]", language) for language in languages_for_locale(lang)])


def chapter_sort(chapter):
    attrs = chapter.get("attributes") or {}
    try:
        number = float(attrs.get("chapter"))
    except (ValueError, TypeError):
        number = float("inf")
    return number, attrs.get("publishAt") or "", chapter.get("id", "")


@memoized("feed", 600)
def get_feed(manga_id, lang):
    languages = languages_for_locale(lang)
    params = [("translatedLanguage[]", value) for value in languages] + rating_params() + [
        ("order[chapter]", "asc"), ("limit", "100"), ("includeExternalUrl", "0"),
        ("includeFuturePublishAt", "0"), ("includeEmptyPages", "0")]
    chapters, offset = [], 0
    while True:
        data = md_get(f"/manga/{manga_id}/feed", params + [("offset", str(offset))])
        batch = data.get("data") or []
        chapters.extend(batch)
        if len(batch) < 100:
            break
        offset += 100
        if offset >= int(os.environ.get("MAX_CHAPTERS", "2000")) and offset < data.get("total", offset+1):
            raise ServiceError(413, tr("chapter_budget"))
    groups = {}
    for chapter in chapters:
        attrs = chapter.get("attributes") or {}
        if not attrs.get("pages") or attrs.get("externalUrl"):
            continue
        number = attrs.get("chapter")
        try:
            number = float(number) if number is not None else None
        except (ValueError, TypeError):
            pass
        key = (attrs.get("volume"), number) if number is not None else ("title", attrs.get("title") or chapter["id"])
        language = attrs.get("translatedLanguage")
        pref = languages.index(language) if language in languages else 99
        current = groups.get(key)
        if current is None or (pref, chapter["id"]) < (current[0], current[1]["id"]):
            groups[key] = (pref, chapter)
    return sorted([value[1] for value in groups.values()], key=chapter_sort)


@memoized("athome", 240)
def get_chapter_files(chapter_id):
    data = md_get(f"/at-home/server/{chapter_id}")
    chapter = data.get("chapter") or {}
    result = {"base_url": (data.get("baseUrl") or "").rstrip("/"),
              "hash": chapter.get("hash") or "", "files": chapter.get("data") or []}
    if not result["base_url"] or not result["hash"] or not result["files"]:
        raise ServiceError(404, tr("chapter_not_found"))
    return result


def refresh_chapter_files(chapter_id, previous):
    def refresh():
        current = get_chapter_files(chapter_id)
        if current == previous:
            store.delete(store.key("athome", [(chapter_id,), {}, "public"]))
            current = get_chapter_files(chapter_id)
        return current
    return store.memo("refresh-athome", [chapter_id, previous], refresh, 5)


def stable_page_bytes(chapter_id, content_hash, filename):
    info = get_chapter_files(chapter_id)
    for attempt in range(2):
        if info["hash"] != content_hash or filename not in info["files"]:
            raise ServiceError(404, tr("content_changed"))
        try:
            return download(f"{info['base_url']}/data/{content_hash}/{filename}", {"User-Agent": API_UA})
        except ServiceError as e:
            if attempt or e.status not in (403, 404, 410):
                raise
            info = refresh_chapter_files(chapter_id, info)


def cover_filename(manga):
    return next(((rel.get("attributes") or {}).get("fileName") for rel in manga.get("relationships", [])
                 if rel.get("type") == "cover_art"), None)


def cover_url(manga):
    filename = cover_filename(manga)
    return public_url() + f"/image/cover/{manga['id']}/{quote(filename, safe='')}" if filename else ""


@app.get("/")
@app.get("/health")
def health():
    return jsonify(status="ok", source="MangaDex")


@app.get("/config")
@app.get("/config/")
def config():
    return jsonify({"MangaDex": {"name": "MangaDex", "apiUrl": public_url(), "detailPath": "/comic/<id>",
        "photoPath": "/photo/<id>/ch/<chapter>", "searchPath": "/search/<text>/<page>",
        "type": "mangadex", "idType": "uuid", "lvgl": True}})


@app.get("/search/<text>")
@app.get("/search/<text>/")
@app.get("/search/<text>/<int:page>")
def search(text, page=1):
    if not text.strip() or page < 1:
        raise ServiceError(400, tr("invalid_query"))
    locale = request_locale()
    data = search_manga(text, page, locale)
    return jsonify(page=page, has_more=page*10 < (data.get("total") or 0), results=[
        {"comic_id": manga["id"], "title": pick_title(manga.get("attributes") or {}, locale),
         "cover_url": cover_url(manga), "pages": 0} for manga in data.get("data") or []])


@app.get("/comic/<manga_id>")
def comic_detail(manga_id):
    valid_uuid(manga_id)
    locale, manga = request_locale(), get_manga(manga_id)
    feed = get_feed(manga_id, locale)
    attrs = manga.get("attributes") or {}
    tags = [(tag.get("attributes", {}).get("name") or {}).get("en") for tag in attrs.get("tags") or []]
    if locale == "en":
        localized_tags = [tag for tag in tags if tag]
    else:
        table = TAG_HANT if locale == "zh-Hant" else TAG_ZH
        localized_tags = [table.get(tag.lower(), tag) for tag in tags if tag]
    result = {"item_id": manga_id, "name": pick_title(attrs, locale),
        "page_count": sum((chapter.get("attributes") or {}).get("pages") or 0 for chapter in feed),
        "cover": cover_url(manga), "tags": localized_tags,
        "total_chapters": len(feed)}
    try:
        result["rate"] = round((get_statistics(manga_id).get("rating") or {}).get("bayesian") or 0, 2)
    except ServiceError:
        pass  # Optional statistics must not prevent reading.
    return jsonify(result)


@app.get("/image/cover/<manga_id>/<filename>")
def stable_cover(manga_id, filename):
    valid_uuid(manga_id)
    if not re.fullmatch(r"[a-zA-Z0-9_.-]+", filename):
        raise ServiceError(400, tr("invalid_cover"))
    return serve(["cover", manga_id, filename], lambda: download(
        f"{MANGADEX_UPLOADS}/covers/{manga_id}/{filename}.256.jpg", {"User-Agent": API_UA}), 256)


@app.get("/comic/<manga_id>/cover")
def comic_cover(manga_id):
    valid_uuid(manga_id)
    def load():
        filename = cover_filename(get_manga(manga_id))
        if not filename:
            raise ServiceError(404, tr("cover_not_found"))
        return download(f"{MANGADEX_UPLOADS}/covers/{manga_id}/{filename}.256.jpg", {"User-Agent": API_UA})
    return serve(["legacy-cover", manga_id], load, 256, ttl=3600)


def resolve_chapter(manga_id, chapter):
    valid_uuid(manga_id)
    feed = get_feed(manga_id, request_locale())
    if not 1 <= chapter <= len(feed):
        raise ServiceError(404, tr("chapter_not_found"))
    return feed[chapter-1]


@app.get("/photo/<manga_id>")
@app.get("/photo/<manga_id>/")
@app.get("/photo/<manga_id>/ch/<int:chapter>")
def photo_list(manga_id, chapter=1):
    obj = resolve_chapter(manga_id, chapter)
    info = get_chapter_files(obj["id"])
    attrs = obj.get("attributes") or {}
    return jsonify(title=attrs.get("title") or tr("chapter_label", number=attrs.get('chapter') or chapter), images=[
        {"url": public_url() + f"/image/chapter/{obj['id']}/{info['hash']}/{quote(filename, safe='')}"}
        for filename in info["files"]])


@app.get("/image/chapter/<chapter_id>/<content_hash>/<filename>")
def stable_page(chapter_id, content_hash, filename):
    valid_uuid(chapter_id)
    if not re.fullmatch(r"[a-fA-F0-9]{32}", content_hash) or not re.fullmatch(r"[a-zA-Z0-9_.-]+", filename):
        raise ServiceError(400, tr("invalid_image_identity"))
    return serve(["page", chapter_id, content_hash, filename], lambda: stable_page_bytes(chapter_id, content_hash, filename))


@app.get("/photo/<manga_id>/ch/<int:chapter>/<page>")
def photo_page(manga_id, chapter, page):
    valid_uuid(manga_id)
    match = re.fullmatch(r"([1-9]\d*)(?:\.jpg)?", page)
    if not match:
        raise ServiceError(400, tr("invalid_page"))
    def load():
        obj = resolve_chapter(manga_id, chapter)
        info = get_chapter_files(obj["id"])
        number = int(match[1])
        if number > len(info["files"]):
            raise ServiceError(404, tr("page_not_found"))
        return stable_page_bytes(obj["id"], info["hash"], info["files"][number-1])
    response = serve(["legacy", manga_id, chapter, page, request_locale()], load, ttl=600)
    response.headers["Cache-Control"] = "private, no-cache"
    response.headers["Vary"] = "User-Agent, Accept-Language"
    return response


@app.errorhandler(404)
def not_found(error):
    return jsonify(code=404, message=tr("route_not_found")), 404
