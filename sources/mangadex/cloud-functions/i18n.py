"""Locale detection and response message translation for the MangaDex source."""
import re

from flask import has_request_context, request

try:
    import zhconv
except ImportError:  # Conversion is best-effort; messages stay Simplified.
    zhconv = None


def to_hant(text):
    return zhconv.convert(text, "zh-tw") if zhconv and text else text


def request_locale():
    """Return ``zh-Hans``, ``zh-Hant`` or ``en`` for the current request."""
    if not has_request_context():
        return "zh-Hans"
    fields = request.headers.get("User-Agent", "").split("/")
    language = fields[6].strip().lower() if len(fields) > 6 else ""
    region = fields[7].strip().upper() if len(fields) > 7 else ""
    choices = []
    if language:
        choices.append((2.0, language, region))
    for item in request.headers.get("Accept-Language", "").split(","):
        tag, _, suffix = item.partition(";")
        tag = tag.strip().replace("_", "-")
        if not tag:
            continue
        quality = 1.0
        match = re.search(r"q=([0-9.]+)", suffix)
        if match:
            try:
                quality = float(match.group(1))
            except ValueError:
                quality = 1.0
        choices.append((quality, tag, ""))
    for _, tag, item_region in sorted(choices, key=lambda item: item[0], reverse=True):
        tag = tag.lower()
        if tag.startswith("zh"):
            if tag in ("zh-hant", "zh-tw", "zh-hk", "zh-mo") or item_region in ("TW", "HK", "MO"):
                return "zh-Hant"
            return "zh-Hans"
        if tag.startswith("en"):
            return "en"
    return "zh-Hans"


_ZH = {
    "budget": "请求预算已耗尽，请稍后重试",
    "integer": "{name} 必须为 1–{maximum} 的整数",
    "boolean": "{name} 必须为布尔值",
    "lvgl_invalid": "lvgl 必须为 8 或 9",
    "coordination": "共享协调状态不可用",
    "rate_state": "共享限流状态不可用",
    "rate_limited": "上游请求额度暂时用尽",
    "inflight": "相同请求正在处理中",
    "image_scheme": "图片地址必须为 HTTP(S)",
    "image_upstream": "图片上游返回 {status}",
    "download_budget": "原图超过下载预算",
    "image_network": "图片下载网络异常",
    "lvgl_dimensions": "LVGL 宽高必须为 1–2047",
    "decode_budget": "原图超过解码像素预算",
    "crop_invalid": "无效的裁剪范围",
    "output_budget": "成品超过响应体预算；请降低 width 或 quality",
    "decode_failed": "上游图片解码失败",
    "image_busy": "图片处理繁忙",
    "cache_corrupt": "缓存记录损坏，请重试",
    "route_not_found": "路由未找到",
    "method_not_allowed": "请求方法不允许",
    "http_error": "请求失败（HTTP {status}）",
    "internal_error": "服务器内部错误",
    "invalid_uuid": "无效的 ID 格式（应为 UUID）",
    "invalid_cover": "无效的封面身份",
    "cover_not_found": "封面未找到",
    "invalid_image_identity": "无效的图片身份",
    "manga_upstream": "MangaDex 上游返回 {status}",
    "manga_network": "MangaDex 上游网络或 JSON 异常",
    "chapter_budget": "章节数量超过预算；未缓存不完整列表",
    "chapter_not_found": "章节不存在",
    "content_changed": "图片内容版本已变更，请重新获取章节列表",
    "invalid_query": "无效的关键词或页码",
    "chapter_label": "第 {number} 章",
    "invalid_page": "无效的页码",
    "page_not_found": "页面不存在",
}

_EN = {
    "budget": "Request budget exhausted; please retry later",
    "integer": "{name} must be an integer between 1 and {maximum}",
    "boolean": "{name} must be a boolean",
    "lvgl_invalid": "lvgl must be 8 or 9",
    "coordination": "Shared coordination state unavailable",
    "rate_state": "Shared rate-limit state unavailable",
    "rate_limited": "Upstream request quota exhausted",
    "inflight": "An identical request is already in progress",
    "image_scheme": "Image URL must use HTTP(S)",
    "image_upstream": "Image upstream returned {status}",
    "download_budget": "Original image exceeds the download budget",
    "image_network": "Image download network error",
    "lvgl_dimensions": "LVGL width and height must be 1–2047",
    "decode_budget": "Original image exceeds the decode pixel budget",
    "crop_invalid": "Invalid crop range",
    "output_budget": "Output exceeds the response budget; reduce width or quality",
    "decode_failed": "Failed to decode the upstream image",
    "image_busy": "Image processing is busy",
    "cache_corrupt": "Cache record corrupted; please retry",
    "route_not_found": "Route not found",
    "method_not_allowed": "Method not allowed",
    "http_error": "Request failed (HTTP {status})",
    "internal_error": "Internal server error",
    "invalid_uuid": "Invalid ID format (UUID expected)",
    "invalid_cover": "Invalid cover identity",
    "cover_not_found": "Cover not found",
    "invalid_image_identity": "Invalid image identity",
    "manga_upstream": "MangaDex upstream returned {status}",
    "manga_network": "MangaDex upstream network or JSON error",
    "chapter_budget": "Chapter count exceeds the budget; incomplete list not cached",
    "chapter_not_found": "Chapter not found",
    "content_changed": "Image content version changed; refresh the chapter list",
    "invalid_query": "Invalid keyword or page",
    "chapter_label": "Chapter {number}",
    "invalid_page": "Invalid page number",
    "page_not_found": "Page not found",
}


def tr(key, **kwargs):
    locale = request_locale()
    template = (_EN if locale == "en" else _ZH).get(key, _EN.get(key, key))
    text = template.format(**kwargs) if kwargs else template
    return to_hant(text) if locale == "zh-Hant" else text
