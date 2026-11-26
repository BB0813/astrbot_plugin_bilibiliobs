"""YouTube 直播状态检测模块

支持两种检测方式：
1. 页面解析（默认，无需 API Key）：请求 ``https://www.youtube.com/{channel}/live``，
   解析页面里的 ``ytInitialPlayerResponse`` 判断是否正在直播。
2. YouTube Data API v3（可选，配置 ``youtube_api_key`` 后优先使用）：
   ``search.list?eventType=live`` 查询，稳定但每次调用消耗 100 配额单位。

所有网络请求都是 aiohttp 异步请求，不会阻塞事件循环；
HTML 解析较耗时，统一放到 ``asyncio.to_thread`` 中执行。
"""

import asyncio
import json
import re
from typing import Dict, Optional
from urllib.parse import urlparse

import aiohttp

from astrbot.api import logger

BASE_URL = "https://www.youtube.com"
API_URL = "https://www.googleapis.com/youtube/v3/search"

UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36"
)

# 规避地区同意页 / 固定英文界面，便于解析
REQUEST_HEADERS = {
    "User-Agent": UA,
    "Accept-Language": "en-US,en;q=0.9",
    "Cookie": "CONSENT=YES+cb.20210328-17-p0.en+FX+111; SOCS=CAI",
}

_CHANNEL_ID_RE = re.compile(r'"externalId":"(UC[\w-]{22})"')
_CHANNEL_ID_RE2 = re.compile(r'"channelId":"(UC[\w-]{22})"')
_OG_TITLE_RE = re.compile(r'<meta property="og:title" content="([^"]*)"')
_OG_IMAGE_RE = re.compile(r'<meta property="og:image" content="([^"]*)"')
_VIDEO_ID_RE = re.compile(r'"videoId":"([\w-]{11})"')


def parse_channel_query(query: str) -> Optional[Dict[str, str]]:
    """解析用户输入的频道标识，返回包含 path（以及可能的 channel_id）的字典

    支持：
    - ``UCxxxxxxxxxxxxxxxxxxxxxx`` 频道 ID
    - ``@handle`` / ``handle``
    - ``https://www.youtube.com/@handle``、``/channel/UCxxx``、``/c/name``、``/user/name``
    """
    if not query:
        return None
    text = query.strip()
    if not text:
        return None

    # 完整链接或省略协议的链接
    if "youtube.com" in text or "youtu.be" in text or text.startswith("http"):
        parsed = urlparse(text if "://" in text else f"https://{text}")
        path = parsed.path.strip("/")
        if not path:
            return None
        return _path_to_channel(f"/{path}")

    if re.fullmatch(r"UC[\w-]{22}", text):
        return {"path": f"/channel/{text}", "channel_id": text}

    handle = text if text.startswith("@") else f"@{text}"
    if not re.fullmatch(r"@[\w.\-]+", handle):
        return None
    return {"path": f"/{handle}"}


def _path_to_channel(path: str) -> Optional[Dict[str, str]]:
    """把 YouTube 路径规范化为频道标识"""
    parts = [p for p in path.split("/") if p]
    if not parts:
        return None
    if parts[0] == "channel" and len(parts) >= 2:
        channel_id = parts[1]
        return {"path": f"/channel/{channel_id}", "channel_id": channel_id}
    if parts[0] in ("c", "user") and len(parts) >= 2:
        return {"path": f"/{parts[0]}/{parts[1]}"}
    if parts[0].startswith("@"):
        return {"path": f"/{parts[0]}"}
    return None


def channel_url(channel: Dict[str, str]) -> str:
    path = channel.get("path") or ""
    if not path.startswith("/"):
        path = "/" + path
    return BASE_URL + path


def channel_key(channel: Dict[str, str]) -> str:
    """频道在订阅表里的唯一键：优先频道 ID，否则用路径"""
    return channel.get("channel_id") or channel.get("path", "")


def _extract_json_after(html: str, marker: str, max_scan: int = 8_000_000):
    """在 HTML 中找到 marker 之后的第一个 JSON 对象并解析

    YouTube 把状态塞在 ``var ytInitialPlayerResponse = {...};`` 这类脚本里，
    简单的非贪婪正则会因为嵌套花括号而截断，这里做一次字符串感知的花括号匹配。
    """
    idx = html.find(marker)
    if idx == -1:
        return None
    start = html.find("{", idx)
    if start == -1:
        return None

    depth = 0
    in_str = False
    escaped = False
    end = min(len(html), start + max_scan)
    for i in range(start, end):
        ch = html[i]
        if in_str:
            if escaped:
                escaped = False
            elif ch == "\\":
                escaped = True
            elif ch == '"':
                in_str = False
        else:
            if ch == '"':
                in_str = True
            elif ch == "{":
                depth += 1
            elif ch == "}":
                depth -= 1
                if depth == 0:
                    try:
                        return json.loads(html[start : i + 1])
                    except Exception:
                        return None
    return None


def _parse_channel_page(html: str, final_url: str = "") -> Optional[Dict[str, str]]:
    """从频道页解析频道名 / 频道ID / 头像"""
    name = ""
    avatar = ""
    m = _OG_TITLE_RE.search(html)
    if m:
        name = m.group(1).strip()
    if not name:
        m = re.search(r"<title>([^<]*)</title>", html)
        if m:
            name = m.group(1).replace("- YouTube", "").strip()
    m = _OG_IMAGE_RE.search(html)
    if m:
        avatar = m.group(1).strip()

    channel_id = ""
    m = _CHANNEL_ID_RE.search(html) or _CHANNEL_ID_RE2.search(html)
    if m:
        channel_id = m.group(1)
    else:
        parsed = urlparse(final_url)
        m = re.search(r"/channel/(UC[\w-]{22})", parsed.path)
        if m:
            channel_id = m.group(1)

    if not name and not channel_id:
        return None
    return {"name": name, "avatar": avatar, "channel_id": channel_id}


def _parse_live_page(html: str) -> Dict[str, object]:
    """解析直播间 / 频道页，判断是否在直播"""
    result: Dict[str, object] = {
        "is_live": False,
        "title": "",
        "video_id": "",
        "thumbnail": "",
        "url": "",
        "author": "",
    }

    player = _extract_json_after(html, "ytInitialPlayerResponse")
    if not isinstance(player, dict):
        # 不是直播间页面（例如被重定向回频道首页），直接判定未开播
        return result

    details = player.get("videoDetails") or {}
    streaming = player.get("streamingData") or {}
    microformat = (player.get("microformat") or {}).get("playerMicroformatRenderer") or {}
    broadcast = microformat.get("liveBroadcastDetails") or {}

    video_id = details.get("videoId") or ""
    if not video_id:
        m = _VIDEO_ID_RE.search(html)
        if m:
            video_id = m.group(1)

    result["video_id"] = video_id
    result["title"] = details.get("title") or ""
    result["author"] = details.get("author") or ""
    if video_id:
        result["url"] = f"https://www.youtube.com/watch?v={video_id}"

    thumbs = (details.get("thumbnail") or {}).get("thumbnails") or []
    if thumbs:
        result["thumbnail"] = thumbs[-1].get("url", "")

    # 直播中：isLive / isLiveNow 为 true，或存在 HLS 播放列表
    # 注意 isLiveContent 对「已结束的直播回放」也为 true，不能作为判据
    is_live = (
        bool(details.get("isLive"))
        or bool(broadcast.get("isLiveNow"))
        or bool(streaming.get("hlsManifestUrl"))
    )
    result["is_live"] = is_live
    return result


def _not_live_result() -> Dict[str, object]:
    return {
        "is_live": False,
        "title": "",
        "video_id": "",
        "thumbnail": "",
        "url": "",
        "author": "",
    }


async def fetch_channel_info(
    session: aiohttp.ClientSession,
    query: str,
    proxy: Optional[str] = None,
    timeout: int = 20,
) -> Optional[Dict[str, str]]:
    """解析频道信息，返回 {name, avatar, channel_id, path}；找不到返回 None"""
    channel = parse_channel_query(query)
    if not channel:
        return None

    url = channel_url(channel)
    try:
        async with session.get(
            url,
            headers=REQUEST_HEADERS,
            proxy=proxy or None,
            timeout=aiohttp.ClientTimeout(total=timeout),
            allow_redirects=True,
        ) as resp:
            if resp.status != 200:
                logger.warning(f"YouTube 频道页请求失败: {url} 状态码 {resp.status}")
                return None
            final_url = str(resp.url)
            html = await resp.text(errors="ignore")
    except Exception as e:
        logger.error(f"请求 YouTube 频道页失败: {e}")
        return None

    parsed = await asyncio.to_thread(_parse_channel_page, html, final_url)
    if not parsed:
        return None

    info = dict(channel)
    info["name"] = parsed.get("name") or channel.get("path", "").lstrip("/")
    info["avatar"] = parsed.get("avatar", "")
    if parsed.get("channel_id"):
        info["channel_id"] = parsed["channel_id"]
        info["path"] = f"/channel/{parsed['channel_id']}"
    return info


async def _fetch_live_via_api(
    session: aiohttp.ClientSession,
    channel_id: str,
    api_key: str,
    proxy: Optional[str],
    timeout: int,
) -> Optional[Dict[str, object]]:
    """通过 YouTube Data API 查询直播状态，失败返回 None 由页面解析兜底"""
    params = {
        "part": "snippet",
        "channelId": channel_id,
        "eventType": "live",
        "type": "video",
        "maxResults": "1",
        "key": api_key,
    }
    try:
        async with session.get(
            API_URL,
            params=params,
            headers={"User-Agent": UA},
            proxy=proxy or None,
            timeout=aiohttp.ClientTimeout(total=timeout),
        ) as resp:
            if resp.status != 200:
                body = await resp.text(errors="ignore")
                logger.warning(
                    f"YouTube Data API 请求失败: 状态码 {resp.status}, 响应: {body[:200]}"
                )
                return None
            data = await resp.json(content_type=None)
    except Exception as e:
        logger.warning(f"YouTube Data API 请求异常: {e}")
        return None

    if not isinstance(data, dict) or data.get("error"):
        if isinstance(data, dict) and data.get("error"):
            logger.warning(f"YouTube Data API 返回错误: {data['error']}")
        return None

    items = data.get("items") or []
    if not items:
        return _not_live_result()

    item = items[0] or {}
    snippet = item.get("snippet") or {}
    video_id = ((item.get("id") or {}).get("videoId")) or ""
    thumbnails = snippet.get("thumbnails") or {}
    thumb = ""
    for size in ("maxres", "standard", "high", "medium", "default"):
        if thumbnails.get(size, {}).get("url"):
            thumb = thumbnails[size]["url"]
            break

    return {
        "is_live": True,
        "title": snippet.get("title") or "",
        "video_id": video_id,
        "thumbnail": thumb,
        "url": f"https://www.youtube.com/watch?v={video_id}" if video_id else "",
        "author": snippet.get("channelTitle") or "",
    }


async def fetch_live_status(
    session: aiohttp.ClientSession,
    channel: Dict[str, str],
    proxy: Optional[str] = None,
    api_key: str = "",
    timeout: int = 20,
) -> Optional[Dict[str, object]]:
    """查询频道当前直播状态

    返回 ``None`` 表示本次无法判断（网络异常 / 429 / 5xx 等），
    调用方应保留原缓存，不要把「取不到」当成「未开播」。
    """
    if api_key and channel.get("channel_id"):
        api_result = await _fetch_live_via_api(
            session, channel["channel_id"], api_key, proxy, timeout
        )
        if api_result is not None:
            return api_result

    url = channel_url(channel).rstrip("/") + "/live"
    try:
        async with session.get(
            url,
            headers=REQUEST_HEADERS,
            proxy=proxy or None,
            timeout=aiohttp.ClientTimeout(total=timeout),
            allow_redirects=True,
        ) as resp:
            if resp.status in (429, 500, 502, 503, 504):
                logger.warning(f"YouTube 直播页请求失败: 状态码 {resp.status}")
                return None
            if resp.status == 404:
                return _not_live_result()
            if resp.status != 200:
                logger.warning(f"YouTube 直播页返回异常状态码: {resp.status}")
                return None
            final_url = str(resp.url)
            html = await resp.text(errors="ignore")
    except Exception as e:
        logger.error(f"请求 YouTube 直播页失败: {e}")
        return None

    # 被重定向到地区同意页 / 登录页时无法判断，交给退避处理
    final_host = urlparse(final_url).netloc.lower()
    if final_host and "youtube.com" not in final_host:
        logger.warning(f"YouTube 请求被重定向到 {final_host}，请检查代理或区域设置")
        return None

    result = await asyncio.to_thread(_parse_live_page, html)

    # 未开播时 /live 通常会被重定向回频道页；不在 /watch 页面一律视为未开播，
    # 避免把频道页里残留的预览播放器数据误判为直播中。
    if "/watch" not in urlparse(final_url).path:
        result["is_live"] = False
    return result
