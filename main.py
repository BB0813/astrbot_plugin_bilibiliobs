import asyncio
import aiohttp
import json
import os
import time
from typing import Dict, List, Optional
from astrbot.api.event import filter, AstrMessageEvent, MessageChain
from astrbot.api.star import Context, Star, register
from astrbot.api import logger, AstrBotConfig
from .bili_login import BilibiliLoginManager
from .youtube_monitor import (
    fetch_channel_info,
    fetch_live_status as fetch_youtube_live_status,
    parse_channel_query,
    channel_key,
    channel_url as channel_url_for,
    is_offline_transition_confirmed,
)

PLUGIN_VERSION = "1.3.2"


def _as_int(value, default: int) -> int:
    """宽容地把配置值转成 int，非法值回退默认值"""
    try:
        return int(value)
    except (TypeError, ValueError):
        return default


def _as_bool(value, default: bool) -> bool:
    if isinstance(value, bool):
        return value
    if isinstance(value, str):
        return value.strip().lower() in ("1", "true", "yes", "on")
    if value is None:
        return default
    return bool(value)


class _AdminCaptureFilter(filter.CustomFilter):
    """只在「本来就已经唤醒 Bot 的私聊」上放行

    AstrBot 的唤醒阶段会把任何命中的 handler 标记为已唤醒，
    所以这里必须先确认这条私聊原本就会唤醒 Bot，
    否则「记录管理员」的监听器会把不该唤醒的私聊变成正常事件，
    影响其他插件的处理和 LLM 触发链路。
    """

    def filter(self, event: AstrMessageEvent, cfg) -> bool:
        try:
            return bool(event.is_private_chat() and event.is_at_or_wake_command)
        except Exception:
            return False


@register("bili_live_notice", "Binbim", "B站/YouTube UP主开播监测插件", PLUGIN_VERSION, "https://github.com/BB0813/astrbot_plugin_bilibiliobs")
class BiliLiveNoticePlugin(Star):
    def __init__(self, context: Context, config: AstrBotConfig = None):
        super().__init__(context)
        self.config = config or {}
        cfg = self.config if isinstance(self.config, dict) else {}
        self.check_interval = _as_int(cfg.get("check_interval", 60), 60)
        self.max_monitors = _as_int(cfg.get("max_monitors", 50), 50)
        self.enable_notifications = _as_bool(cfg.get("enable_notifications", True), True)
        self.enable_end_notifications = _as_bool(cfg.get("enable_end_notifications", True), True)
        # YouTube 相关配置
        self.youtube_enabled = _as_bool(cfg.get("youtube_enabled", False), False)
        self.youtube_check_interval = max(60, _as_int(cfg.get("youtube_check_interval", 180), 180))
        self.youtube_api_key = str(cfg.get("youtube_api_key", "") or "").strip()
        self.youtube_proxy = str(cfg.get("youtube_proxy", "") or "").strip()
        # 按会话隔离的订阅数据: {unified_msg_origin: {uid: {uname, room_id, added_by, added_time, at_all}}}
        self.monitored_uids: Dict[str, Dict[str, Dict]] = {}
        # 按会话隔离的直播状态缓存: {unified_msg_origin: {uid: live_status}}
        # 修复：每个会话独立的缓存，避免同一UP主在多群订阅时只有第一个群能收到通知
        self.live_status_cache: Dict[str, Dict[str, int]] = {}
        self.uid_error_counts: Dict[str, int] = {}
        self.uid_skip_until: Dict[str, float] = {}
        # YouTube 订阅与状态缓存: {origin: {channel_key: {...}}} / {origin: {channel_key: bool}}
        self.youtube_monitors: Dict[str, Dict[str, Dict]] = {}
        self.youtube_status_cache: Dict[str, Dict[str, bool]] = {}
        self.yt_error_counts: Dict[str, int] = {}
        self.yt_skip_until: Dict[str, float] = {}
        self.yt_offline_counts: Dict[str, int] = {}
        self.current_interval = self.check_interval
        self._last_rate_limited = False
        self._init_lock = asyncio.Lock()
        self._save_lock = asyncio.Lock()
        self._initialized = False
        self.monitor_task = None
        self.youtube_task = None
        self.session = None
        # 管理员私聊会话（用于 Cookie 失效通知 / 扫码登录），持久化到配置文件
        self._admin_origin: str = ""
        # 配置文件路径
        self.config_file = os.path.join(self._get_data_dir(), "monitor_config.json")
        # 登录管理器
        self.login_manager = BilibiliLoginManager(
            context,
            self._save_cookie_to_config,
            admin_id="",
        )
        # Cookie 失效通知冷却，避免接口持续返回 -101 时反复私聊管理员
        self._cookie_notify_until = 0.0
        # 启动初始化任务（AstrBot 4.x 也会调用 initialize()，内部有幂等保护）
        self._init_task = asyncio.create_task(self.initialize())
        self._init_task.add_done_callback(self._log_init_task_error)

    @staticmethod
    def _log_init_task_error(task: asyncio.Task):
        if task.cancelled():
            return
        exc = task.exception()
        if exc:
            logger.error(f"插件初始化任务异常: {exc}")

    def _get_data_dir(self) -> str:
        """获取插件数据目录（规范路径：data/plugin_data/bili_live_notice）"""
        try:
            from astrbot.api.star import StarTools
            return str(StarTools.get_data_dir("bili_live_notice"))
        except Exception as e:
            # 兜底路径，正常运行时不会走到这里
            logger.warning(f"获取插件数据目录失败，回退到本地目录: {e}")
            base = os.path.join(os.path.expanduser("~"), ".astrbot", "plugin_data", "bili_live_notice")
            os.makedirs(base, exist_ok=True)
            return base

    def _iter_legacy_config_files(self) -> list:
        """列出历史版本遗留的监控配置文件路径（新 -> 旧），仅返回实际存在的

        注意：此方法**只读取**旧文件用于一次性迁移，插件本身不再向这些位置写入。
        迁移完成后，配置统一保存到 data/plugin_data/bili_live_notice/。
        """
        paths = []
        try:
            from astrbot.core.utils.astrbot_path import get_astrbot_data_path
            # 只读探测：v1.2.1 及更早版本曾把监控配置写进插件代码目录下，
            # 这里读取它以迁移旧订阅，不在此处做任何写入
            paths.append(os.path.join(
                get_astrbot_data_path(), "plugins", "bili_live_notice", "monitor_config.json"))
        except Exception:
            pass
        # 只读探测：数据目录不可用时的同名兜底位置
        paths.append(os.path.join(
            os.path.expanduser("~"), ".astrbot", "bili_live_notice", "monitor_config.json"))
        # 只读探测：v1.0.0 写在插件代码目录里的配置
        paths.append(os.path.join(os.path.dirname(__file__), "monitor_config.json"))
        return [p for p in paths if os.path.exists(p)]

    async def ensure_session(self):
        if not self.session or self.session.closed:
            self.session = aiohttp.ClientSession(
                timeout=aiohttp.ClientTimeout(total=10),
                connector=aiohttp.TCPConnector(limit=10, limit_per_host=5)
            )
            logger.info("HTTP会话已创建")

    async def initialize(self):
        """插件初始化方法"""
        async with self._init_lock:
            if self._initialized:
                logger.info("插件已初始化，跳过")
                return
            try:
                logger.info("正在初始化B站开播监测插件...")

                # 初始化HTTP会话
                await self.ensure_session()

                # 加载配置文件
                await self.load_config()

                # 统计总监控数
                total = sum(len(uids) for uids in self.monitored_uids.values())
                yt_total = sum(len(v) for v in self.youtube_monitors.values())
                logger.info(f"已加载 {total} 个B站监控配置、{yt_total} 个YouTube订阅")

                # 启动监控任务
                if not self.monitor_task or self.monitor_task.done():
                    self.monitor_task = asyncio.create_task(self.monitor_live_status())
                    logger.info("B站监控任务已启动")

                if not self.youtube_task or self.youtube_task.done():
                    self.youtube_task = asyncio.create_task(self.monitor_youtube_status())
                    logger.info("YouTube监控任务已启动")

                self._initialized = True
                logger.info("B站开播监测插件初始化完成")

            except Exception as e:
                logger.error(f"插件初始化失败: {e}")
                await self._cleanup_resources()
                # 不再向上抛出：initialize() 由 AstrBot 直接 await，
                # 抛出会中断整个插件加载流程；这里降级为可用的空配置状态。

    async def load_config(self):
        """加载监控配置文件，支持旧格式自动迁移"""
        try:
            if os.path.exists(self.config_file):
                source = self.config_file
            else:
                # 数据目录变更（v1.2.2 起改为 data/plugin_data/），兼容旧路径迁移
                source = next(iter(self._iter_legacy_config_files()), None)
                if source:
                    logger.info(f"检测到旧路径配置文件，正在迁移: {source}")
                else:
                    logger.info("配置文件不存在，使用默认配置")
                    return

            with open(source, "r", encoding="utf-8") as f:
                data = json.load(f)

            raw = data.get("monitored_uids", {}) or {}
            # 检测旧格式并自动迁移
            if raw and _is_old_format(raw):
                logger.info("检测到旧版订阅格式，正在自动迁移...")
                self.monitored_uids = _migrate_old_format(raw)
                logger.info(
                    f"迁移完成，共 {sum(len(v) for v in self.monitored_uids.values())} 条订阅"
                )
            else:
                self.monitored_uids = raw

            # live_status_cache 按会话隔离：{origin: {uid: status}}
            old_cache = data.get("live_status_cache", {}) or {}
            if old_cache and isinstance(old_cache, dict):
                first_val = next(iter(old_cache.values()), None)
                if first_val is not None and not isinstance(first_val, dict):
                    # 旧版全局缓存 {uid: status}：继承到每个会话，避免误报开播
                    self.live_status_cache = {
                        origin: dict(old_cache) for origin in self.monitored_uids
                    }
                    logger.info("旧版全局缓存已迁移为按会话隔离，并继承旧状态避免误报开播")
                else:
                    self.live_status_cache = old_cache
            else:
                self.live_status_cache = {}

            self.enable_notifications = _as_bool(
                data.get("enable_notifications", self.enable_notifications),
                self.enable_notifications,
            )
            self.enable_end_notifications = _as_bool(
                data.get("enable_end_notifications", self.enable_end_notifications),
                self.enable_end_notifications,
            )

            # YouTube 订阅与状态缓存
            yt_monitors = data.get("youtube_monitors", {}) or {}
            self.youtube_monitors = yt_monitors if isinstance(yt_monitors, dict) else {}
            yt_cache = data.get("youtube_status_cache", {}) or {}
            self.youtube_status_cache = yt_cache if isinstance(yt_cache, dict) else {}
            admin_origin = data.get("admin_origin", "") or ""
            if isinstance(admin_origin, str) and admin_origin:
                self._admin_origin = admin_origin
                self.login_manager.set_admin_id(admin_origin)

            total = sum(len(uids) for uids in self.monitored_uids.values())
            yt_total = sum(len(v) for v in self.youtube_monitors.values())
            logger.info(f"已加载 {total} 个B站监控配置、{yt_total} 个YouTube订阅")

            if source != self.config_file:
                await self.save_config()
                logger.info(f"已迁移配置到 {self.config_file}（原文件可自行删除）")
        except Exception as e:
            logger.error(f"加载配置文件失败: {e}")

    async def save_config(self):
        """保存监控配置到文件（原子写入，避免进程被强杀时写出半截 JSON）"""
        async with self._save_lock:
            tmp_path = self.config_file + ".tmp"
            try:
                data = {
                    "monitored_uids": self.monitored_uids,
                    "live_status_cache": self.live_status_cache,
                    "enable_notifications": self.enable_notifications,
                    "enable_end_notifications": self.enable_end_notifications,
                    "youtube_monitors": getattr(self, "youtube_monitors", {}),
                    "youtube_status_cache": getattr(self, "youtube_status_cache", {}),
                    "admin_origin": getattr(self, "_admin_origin", ""),
                }
                with open(tmp_path, "w", encoding="utf-8") as f:
                    json.dump(data, f, ensure_ascii=False, indent=2)
                os.replace(tmp_path, self.config_file)
                logger.debug("配置文件已保存")
            except Exception as e:
                logger.error(f"保存配置文件失败: {e}")
                try:
                    if os.path.exists(tmp_path):
                        os.remove(tmp_path)
                except Exception:
                    pass

    def _get_bilibili_headers(self) -> Dict[str, str]:
        """获取B站API请求头，支持Cookie"""
        headers = {
            "Content-Type": "application/json",
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36"
        }
        cookie = self.config.get("bilibili_cookie", "") if isinstance(self.config, dict) else ""
        if cookie:
            headers["Cookie"] = cookie
        return headers

    async def _save_cookie_to_config(self, cookie: str):
        """保存Cookie到配置（登录管理器回调）

        走 AstrBot 的正规配置接口持久化，不再自行拼路径写入 data/config 目录。
        """
        try:
            if isinstance(self.config, dict):
                self.config["bilibili_cookie"] = cookie

            save_async = getattr(self.config, "save_config_async", None)
            if callable(save_async):
                await save_async()
            else:
                save_sync = getattr(self.config, "save_config", None)
                if callable(save_sync):
                    save_sync()
                else:
                    logger.warning("当前配置对象不支持持久化，Cookie 仅在本次运行内生效")
                    return
            logger.info("Cookie已保存到插件配置")
        except Exception as e:
            logger.error(f"保存Cookie到配置失败: {e}")

    async def _notify_cookie_invalid(self, cookie: str, reason: str = ""):
        """Cookie 失效通知（带冷却，避免接口持续报错时反复私聊管理员）"""
        now = time.monotonic()
        if now < self._cookie_notify_until:
            return
        self._cookie_notify_until = now + 3600
        await self.login_manager.check_and_notify_cookie_invalid(cookie, reason)


    async def get_live_status(self, uid: str) -> Dict:
        """获取指定UID的直播状态"""
        try:
            batch = await self.get_live_status_batch([uid])
            if batch and uid in batch:
                return batch[uid]
        except asyncio.TimeoutError:
            logger.error(f"获取UID {uid} 直播状态超时")
        except aiohttp.ClientError as e:
            logger.error(f"网络请求错误 (UID: {uid}): {e}")
        except json.JSONDecodeError as e:
            logger.error(f"JSON解析错误 (UID: {uid}): {e}")
        except ValueError as e:
            logger.error(f"UID格式错误: {uid}, {e}")
        except Exception as e:
            logger.error(f"获取UID {uid} 直播状态失败: {e}")

        return {"live_status": 0, "room_id": 0, "title": "", "uname": "", "cover": ""}

    async def get_live_status_batch(self, uids: list[str]) -> Optional[Dict[str, Dict]]:
        """批量获取多个UID的直播状态，返回以字符串UID为键的字典

        返回 None 表示本次请求整体失败（网络异常 / 非200状态码 / 业务错误码），
        调用方必须据此跳过通知与缓存更新，绝不能把"取不到数据"当成"全部未开播"。
        返回字典时只包含 B站真正返回了数据的 uid，缺失的 uid 由调用方按需处理。
        """
        result_map: Dict[str, Dict] = {}
        succeeded = False
        try:
            await self.ensure_session()
            url = "https://api.live.bilibili.com/room/v1/Room/get_status_info_by_uids"
            data = {"uids": [int(u) for u in uids]}
            headers = self._get_bilibili_headers()
            timeout = aiohttp.ClientTimeout(total=10)
            async with self.session.post(url, json=data, headers=headers, timeout=timeout) as response:
                if response.status == 200:
                    body = await response.json()
                    if body.get("code") == 0:
                        succeeded = True
                        self._last_rate_limited = False
                        data_obj = body.get("data", {})
                        if isinstance(data_obj, dict):
                            for u in uids:
                                key = str(u)
                                user_data = data_obj.get(key)
                                if user_data:
                                    result_map[str(u)] = {
                                        "live_status": user_data.get("live_status", 0),
                                        "room_id": user_data.get("room_id", 0),
                                        "title": user_data.get("title", ""),
                                        "uname": user_data.get("uname", ""),
                                        "cover": user_data.get("cover_from_user", "")
                                    }
                        elif isinstance(data_obj, list):
                            by_uid = {}
                            for entry in data_obj:
                                uid_val = str(entry.get("uid") or entry.get("mid") or "")
                                if uid_val:
                                    by_uid[uid_val] = entry
                            for u in uids:
                                entry = by_uid.get(str(u))
                                if entry:
                                    result_map[str(u)] = {
                                        "live_status": entry.get("live_status", 0),
                                        "room_id": entry.get("room_id", 0),
                                        "title": entry.get("title", ""),
                                        "uname": entry.get("uname", ""),
                                        "cover": entry.get("cover_from_user", "")
                                    }
                    else:
                        logger.warning(f"B站API返回错误码: {body.get('code')}, 消息: {body.get('message', '未知错误')}")
                        # 检测Cookie失效（-101错误）
                        if body.get('code') == -101:
                            cookie = self.config.get("bilibili_cookie", "") if isinstance(self.config, dict) else ""
                            if cookie:
                                asyncio.create_task(self._notify_cookie_invalid(cookie, "B站API返回-101错误"))
                elif response.status == 429:
                    self._last_rate_limited = True
                    logger.warning(f"B站API请求频率限制，状态码: {response.status}")
                else:
                    logger.warning(f"B站API请求失败，状态码: {response.status}")
        except Exception as e:
            logger.error(f"批量获取直播状态失败: {e}")

        # 失败时返回 None，让调用方跳过本轮，而不是收到一批伪造的 live_status=0
        return result_map if succeeded else None

    async def monitor_live_status(self):
        """监控直播状态的后台任务"""
        consecutive_errors = 0
        max_consecutive_errors = 5

        while True:
            try:
                if not self.monitored_uids:
                    await asyncio.sleep(self.check_interval)
                    continue

                # 收集所有需要检查的UID（去重）
                all_uids = set()
                for origin_uids in self.monitored_uids.values():
                    all_uids.update(origin_uids.keys())

                if not all_uids:
                    await asyncio.sleep(self.check_interval)
                    continue

                # 批量查询状态
                now = asyncio.get_running_loop().time()
                uids_to_check = [uid for uid in all_uids if self.uid_skip_until.get(uid, 0) <= now]
                if not uids_to_check:
                    # 修复：所有 uid 都在退避中，直接跳过本轮，避免向 B站 API 传空列表
                    # 空列表会导致 API 返回 "invalid params" 并进一步加剧退避，形成死循环
                    await asyncio.sleep(self.current_interval)
                    continue
                status_map = await self.get_live_status_batch(uids_to_check)
                if status_map is None:
                    # 获取失败：本轮既不发送通知，也不更新直播状态缓存
                    # 否则接口抖动会被误判成"全部下播"（假下播刷屏），
                    # 缓存被刷成0后，接口恢复时在播主播又会被当成"刚开播"重推一遍
                    consecutive_errors += 1
                    logger.warning(f"批量获取直播状态失败，本轮跳过通知与缓存更新（连续第{consecutive_errors}次）")
                    if self._last_rate_limited:
                        self.current_interval = min(300, max(self.check_interval, int(self.current_interval * 2)))
                    await asyncio.sleep(self.current_interval)
                    continue

                queried_uids = set(uids_to_check)
                cache_changed = False

                # 按会话逐个检测并发送通知
                for origin, origin_uids in dict(self.monitored_uids).items():
                    # 确保每个会话都有独立的缓存
                    if origin not in self.live_status_cache:
                        self.live_status_cache[origin] = {}
                        cache_changed = True

                    for uid, monitor_info in dict(origin_uids).items():
                        # 本轮未查询（处于退避中）的 uid：没有新数据，保持缓存原值
                        # 不能当成"未开播"，否则退避中的 uid 会被反复误报下播并钉死在退避里
                        if uid not in queried_uids:
                            continue

                        current_status = status_map.get(uid)
                        # B站未返回该 uid 数据，或返回的是空记录：只累计退避
                        # 不改缓存、不发通知，避免把"取不到数据"误判成"已下播"
                        if current_status is None or (
                            not current_status.get("uname") and current_status.get("room_id", 0) == 0
                        ):
                            cnt = self.uid_error_counts.get(uid, 0) + 1
                            self.uid_error_counts[uid] = cnt
                            self.uid_skip_until[uid] = now + min(300, 30 * cnt)
                            continue

                        self.uid_error_counts.pop(uid, None)
                        self.uid_skip_until.pop(uid, None)

                        # 修复：每个会话使用独立的缓存来判断状态变化
                        previous_status = self.live_status_cache[origin].get(uid, 0)
                        new_status = current_status.get("live_status", 0)

                        # 检测到开播
                        if new_status == 1 and previous_status != 1:
                            await self.send_live_notification(uid, current_status, origin, monitor_info)

                        # 检测到关播
                        if previous_status == 1 and new_status != 1:
                            await self.send_end_notification(uid, current_status, origin, monitor_info)

                        # 更新当前会话的缓存
                        self.live_status_cache[origin][uid] = new_status
                        if new_status != previous_status:
                            cache_changed = True

                # 修复（#10）：直播状态缓存必须随每轮检查落盘。
                # 桌面端"重启后端"是直接结束进程，terminate() 不一定有机会执行，
                # 只靠命令触发保存会让重启后拿到过期/空缓存，所有在播主播被重新推一遍。
                if cache_changed:
                    await self.save_config()

                # 重置错误计数器
                consecutive_errors = 0

                # 基于限流动态调整间隔
                await asyncio.sleep(self.current_interval)
                if self._last_rate_limited:
                    self.current_interval = min(300, max(self.check_interval, int(self.current_interval * 2)))
                else:
                    self.current_interval = max(self.check_interval, int(self.current_interval * 0.75))

            except asyncio.CancelledError:
                logger.info("监控任务被取消")
                break
            except Exception as e:
                consecutive_errors += 1
                logger.error(f"监控任务出错 (第{consecutive_errors}次): {e}")

                if consecutive_errors >= max_consecutive_errors:
                    wait_time = min(300, 60 * consecutive_errors)
                    logger.warning(f"连续错误{consecutive_errors}次，等待{wait_time}秒后重试")
                    await asyncio.sleep(wait_time)
                else:
                    await asyncio.sleep(self.current_interval)

    def _build_message_chain(self, template: str, uname: str, title: str, room_id: int, cover: str, at_all: bool = False) -> MessageChain:
        """根据模板构建消息链"""
        try:
            # {cover} 只是用来标记「这里放封面」的占位符，实际图片单独追加
            text = template.format(uname=uname, title=title, room_id=room_id, cover="")
        except (KeyError, IndexError, ValueError) as e:
            # 用户模板写错占位符时不能让整条通知失败
            logger.warning(f"通知模板占位符无效（{e}），已回退为默认文案")
            text = (
                f"🔴 {uname} 开播啦！\n"
                f"📺 直播标题: {title}\n"
                f"🔗 直播间: https://live.bilibili.com/{room_id}"
            )
        chain = MessageChain()
        if at_all:
            chain.at_all()
        chain.message(text)
        if cover:
            chain.url_image(cover)
        return chain

    def _get_notify_template(self, is_live: bool) -> str:
        """获取通知模板"""
        if is_live:
            default = "🔴 {uname} 开播啦！\n📺 直播标题: {title}\n🔗 直播间: https://live.bilibili.com/{room_id}"
        else:
            default = "⚫ {uname} 已结束直播"
        key = "live_notify_template" if is_live else "end_notify_template"
        if isinstance(self.config, dict):
            return str(self.config.get(key) or default)
        return default

    async def send_live_notification(self, uid: str, status_info: Dict, origin: str, monitor_info: Dict):
        """发送开播通知"""
        try:
            if not self.enable_notifications:
                logger.info("已禁用开播通知，跳过发送")
                return
            uname = status_info.get("uname", "未知UP主")
            title = status_info.get("title", "无标题")
            room_id = status_info.get("room_id", 0)
            cover = status_info.get("cover", "")
            at_all = monitor_info.get("at_all", False)

            template = self._get_notify_template(is_live=True)
            message_chain = self._build_message_chain(template, uname, title, room_id, cover, at_all)
            await self.context.send_message(origin, message_chain)
            logger.info(f"开播通知已发送: {uname}")
        except Exception as e:
            logger.error(f"发送开播通知失败: {e}")

    async def send_end_notification(self, uid: str, status_info: Dict, origin: str, monitor_info: Dict):
        """发送关播通知"""
        try:
            if not self.enable_notifications or not self.enable_end_notifications:
                return
            uname = status_info.get("uname", "未知UP主")
            room_id = status_info.get("room_id", 0)
            cover = status_info.get("cover", "")
            at_all = monitor_info.get("at_all", False)

            template = self._get_notify_template(is_live=False)
            message_chain = self._build_message_chain(template, uname, "", room_id, cover, at_all)
            await self.context.send_message(origin, message_chain)
            logger.info(f"关播通知已发送: {uname}")
        except Exception as e:
            logger.error(f"发送关播通知失败: {e}")

    # ------------------------------------------------------------------
    # YouTube 监控
    # ------------------------------------------------------------------

    def _get_yt_template(self, is_live: bool) -> str:
        """获取 YouTube 通知模板"""
        if is_live:
            default = (
                "🔴 {uname} 在YouTube开播啦！\n"
                "📺 直播标题: {title}\n"
                "🔗 直播间: {url}"
            )
        else:
            default = "⚫ {uname} 的YouTube直播已结束"
        key = "youtube_live_notify_template" if is_live else "youtube_end_notify_template"
        if isinstance(self.config, dict):
            template = self.config.get(key) or default
            return str(template)
        return default

    def _build_yt_message_chain(
        self,
        template: str,
        uname: str,
        title: str,
        url: str,
        thumbnail: str,
        at_all: bool = False,
    ) -> MessageChain:
        """构建 YouTube 通知消息链"""
        try:
            text = template.format(uname=uname, title=title, url=url, cover="")
        except (KeyError, IndexError, ValueError) as e:
            # 用户模板写错占位符时不能让通知整个失败
            logger.warning(f"YouTube 通知模板占位符无效（{e}），已回退为默认模板")
            text = f"🔴 {uname} 开播啦！\n📺 {title}\n🔗 {url}"
        chain = MessageChain()
        if at_all:
            chain.at_all()
        chain.message(text)
        if thumbnail:
            chain.url_image(thumbnail)
        return chain

    async def send_youtube_notification(
        self,
        key: str,
        channel_info: Dict,
        live_info: Dict,
        origin: str,
        monitor_info: Dict,
    ):
        """发送 YouTube 开播通知"""
        try:
            if not self.enable_notifications:
                return

            uname = (
                live_info.get("author")
                or channel_info.get("name")
                or monitor_info.get("name")
                or key
            )
            title = live_info.get("title", "")
            url = (
                live_info.get("url", "")
                or channel_info.get("url", "")
                or monitor_info.get("url", "")
            )
            thumbnail = live_info.get("thumbnail", "")
            at_all = monitor_info.get("at_all", False)

            template = self._get_yt_template(is_live=True)
            message_chain = self._build_yt_message_chain(
                template, uname, title, url, thumbnail, at_all
            )
            await self.context.send_message(origin, message_chain)
            logger.info(f"YouTube 开播通知已发送: {uname}")
        except Exception as e:
            logger.error(f"发送YouTube通知失败: {e}")

    async def _check_youtube_channels(self, channels: List[Dict]) -> Dict[str, Optional[Dict]]:
        """并发查询多个 YouTube 频道的直播状态

        返回 {channel_key: status}；status 为 None 表示该频道本次无法判断。
        """
        results: Dict[str, Optional[Dict]] = {}

        async def _one(channel: Dict):
            key = channel_key(channel)
            try:
                status = await fetch_youtube_live_status(
                    self.session,
                    channel,
                    proxy=self.youtube_proxy,
                )
            except Exception as e:
                logger.error(f"查询YouTube频道 {key} 失败: {e}")
                status = None
            results[key] = status

        # 限制并发，避免一次性打满连接池
        semaphore = asyncio.Semaphore(3)

        async def _guarded(channel: Dict):
            async with semaphore:
                await _one(channel)

        await asyncio.gather(*(_guarded(c) for c in channels))
        return results

    async def monitor_youtube_status(self):
        """YouTube 直播状态监控任务"""
        consecutive_errors = 0

        while True:
            try:
                if not self.youtube_enabled or not self.youtube_monitors:
                    await asyncio.sleep(max(60, self.youtube_check_interval))
                    continue

                await self.ensure_session()

                # 收集去重后的频道（同一个频道可能被多个会话订阅）
                channels: Dict[str, Dict] = {}
                for origin_channels in self.youtube_monitors.values():
                    for key, info in origin_channels.items():
                        if key not in channels:
                            channels[key] = info

                if not channels:
                    await asyncio.sleep(max(60, self.youtube_check_interval))
                    continue

                now = asyncio.get_running_loop().time()
                to_check = {
                    key: info
                    for key, info in channels.items()
                    if self.yt_skip_until.get(key, 0) <= now
                }
                if not to_check:
                    await asyncio.sleep(max(60, self.youtube_check_interval))
                    continue

                status_map = await self._check_youtube_channels(list(to_check.values()))
                cache_changed = False
                offline_confirmed: Dict[str, bool] = {}

                for key, live_info in status_map.items():
                    if live_info is None:
                        self.yt_offline_counts.pop(key, None)
                        continue

                    if live_info.get("is_live"):
                        self.yt_offline_counts.pop(key, None)
                        offline_confirmed[key] = True
                        continue

                    was_live = any(
                        cache.get(key) is True
                        for cache in self.youtube_status_cache.values()
                    )
                    if not was_live:
                        self.yt_offline_counts.pop(key, None)
                        offline_confirmed[key] = True
                        continue

                    offline_count = self.yt_offline_counts.get(key, 0) + 1
                    self.yt_offline_counts[key] = offline_count
                    offline_confirmed[key] = is_offline_transition_confirmed(
                        was_live, offline_count
                    )

                for origin, origin_channels in dict(self.youtube_monitors).items():
                    if origin not in self.youtube_status_cache:
                        self.youtube_status_cache[origin] = {}
                        cache_changed = True

                    for key, monitor_info in dict(origin_channels).items():
                        if key not in to_check:
                            continue

                        live_info = status_map.get(key)
                        if live_info is None:
                            # 取不到数据：只累计退避，不改缓存、不发通知
                            cnt = self.yt_error_counts.get(key, 0) + 1
                            self.yt_error_counts[key] = cnt
                            self.yt_skip_until[key] = now + min(1800, 60 * cnt)
                            continue

                        self.yt_error_counts.pop(key, None)
                        self.yt_skip_until.pop(key, None)

                        is_live = bool(live_info.get("is_live"))
                        if not is_live and not offline_confirmed.get(key, False):
                            continue

                        previous = self.youtube_status_cache[origin].get(key)
                        channel_info = dict(channels.get(key, {}))
                        channel_info.update(to_check.get(key, {}))

                        if is_live and previous is not True:
                            await self.send_youtube_notification(
                                key, channel_info, live_info, origin, monitor_info
                            )

                        self.youtube_status_cache[origin][key] = is_live
                        if is_live != previous:
                            cache_changed = True
                        if not is_live:
                            self.yt_offline_counts.pop(key, None)

                if cache_changed:
                    await self.save_config()

                consecutive_errors = 0
                await asyncio.sleep(max(60, self.youtube_check_interval))

            except asyncio.CancelledError:
                logger.info("YouTube监控任务被取消")
                break
            except Exception as e:
                consecutive_errors += 1
                logger.error(f"YouTube监控任务出错 (第{consecutive_errors}次): {e}")
                await asyncio.sleep(min(600, 60 * consecutive_errors))

    def _count_total_monitors(self) -> int:
        """统计所有会话的总监控数"""
        return sum(len(uids) for uids in self.monitored_uids.values())

    def _count_total_youtube(self) -> int:
        """统计所有会话的 YouTube 订阅数"""
        return sum(len(channels) for channels in self.youtube_monitors.values())

    def _get_current_origin_monitors(self, origin: str) -> Dict[str, Dict]:
        """获取当前会话的订阅列表"""
        return self.monitored_uids.get(origin, {})

    def _get_admin_origin(self) -> str:
        return self._admin_origin

    def _get_configured_admins(self) -> List[str]:
        """读取 AstrBot 主配置里真实配置的管理员 ID

        默认配置里有一个占位值 ``astrbot``，它不是真实的用户 ID，
        这里要排除掉，否则会误判成「已配置管理员」。
        """
        try:
            cfg = self.context.get_config()
            admins = cfg.get("admins_id", []) or []
            if isinstance(admins, str):
                admins = [admins]
            return [str(a) for a in admins if a and str(a) != "astrbot"]
        except Exception:
            return []

    def _is_authorized_admin(self, event: AstrMessageEvent) -> bool:
        """判断发送者是否为管理员

        1. AstrBot 配置了 admins_id 时，严格以它为准（waking 阶段会写好 event.role）；
        2. 未配置 admins_id 时，退化为「首个使用该命令的用户即为管理员」。
        """
        try:
            if event.is_admin():
                return True
        except Exception:
            pass

        # 已配置管理员名单：非名单内用户一律拒绝，不能再退化到「首个使用者」
        if self._get_configured_admins():
            return False

        if not self._admin_origin:
            return True  # 未配置管理员，首个使用者即为管理员

        return event.unified_msg_origin == self._admin_origin

    async def _remember_admin(self, event: AstrMessageEvent):
        """记录管理员私聊会话（用于 Cookie 失效通知 / 扫码登录）"""
        origin = event.unified_msg_origin
        if not origin or origin == self._admin_origin:
            return
        self._admin_origin = origin
        self.login_manager.set_admin_id(origin)
        logger.info(f"已记录管理员会话: {origin}")
        await self.save_config()

    @filter.event_message_type(filter.EventMessageType.PRIVATE_MESSAGE)
    @filter.custom_filter(_AdminCaptureFilter)
    async def handle_private_message(self, event: AstrMessageEvent):
        """私聊消息：记录首个管理员会话，供 Cookie 失效通知使用

        过滤器保证只在「尚未记录管理员」且「消息本来就已经唤醒 Bot」时触发，
        因此不会把原本不会唤醒 Bot 的私聊变成唤醒事件，也不影响 LLM 正常回复。
        """
        if self._admin_origin:
            return
        if not self._is_authorized_admin(event):
            return
        await self._remember_admin(event)

    @filter.regex(r"^(更新cookie|更新b站cookie|b站登录|bilibili登录)$")
    @filter.event_message_type(filter.EventMessageType.PRIVATE_MESSAGE)
    async def handle_login_command(self, event: AstrMessageEvent):
        """私聊管理员命令：扫码续期 B站 Cookie

        注意：这里不能用 `@filter.command("")`。空指令名会被拼成空字符串，
        只有「整条消息为空」才会命中，`更新cookie` 永远匹配不到。
        """
        message_text = (event.message_str or "").strip().lower()
        if message_text not in ("更新cookie", "更新b站cookie", "b站登录", "bilibili登录"):
            return
        if not self._is_authorized_admin(event):
            yield event.plain_result("❌ 仅管理员可以执行此操作")
            return
        await self._remember_admin(event)
        await self.login_manager.start_login_flow(event, event.unified_msg_origin)

    @filter.command("添加监控")
    async def add_monitor(self, event: AstrMessageEvent):
        """添加UP主监控"""
        try:
            args = event.message_str.strip().split()
            if len(args) < 2:
                yield event.plain_result("❌ 使用方法: /添加监控 <UID> [at_all]\n例如: /添加监控 123456\n可选参数 at_all 表示开播时@全体成员")
                return

            uid = args[1]
            if not uid.isdigit():
                yield event.plain_result("❌ UID必须是数字")
                return

            origin = event.unified_msg_origin

            # 检查当前会话是否已订阅此UID
            origin_uids = self.monitored_uids.get(origin, {})
            if uid in origin_uids:
                yield event.plain_result(f"❌ 当前会话已订阅UID {uid}，请勿重复添加")
                return

            # 数量限制（按当前会话）
            if len(origin_uids) >= self.max_monitors:
                yield event.plain_result(f"❌ 当前会话监控数量已达上限({self.max_monitors})")
                return

            # 检查UP主是否存在
            status_info = await self.get_live_status(uid)
            if not status_info.get("uname"):
                yield event.plain_result(f"❌ 未找到UID为 {uid} 的UP主")
                return

            # 解析 at_all 参数
            at_all = "at_all" in args

            # 添加到当前会话的监控列表
            if origin not in self.monitored_uids:
                self.monitored_uids[origin] = {}
            self.monitored_uids[origin][uid] = {
                "uname": status_info.get("uname", ""),
                "room_id": status_info.get("room_id", 0),
                "added_by": event.get_sender_name(),
                "added_time": asyncio.get_running_loop().time(),
                "at_all": at_all
            }
            # 修复：按会话隔离的缓存
            if origin not in self.live_status_cache:
                self.live_status_cache[origin] = {}
            self.live_status_cache[origin][uid] = status_info["live_status"]

            await self.save_config()

            uname = status_info.get("uname", "未知UP主")
            at_all_tip = "（开播时@全体成员）" if at_all else ""
            yield event.plain_result(f"✅ 已添加 {uname}(UID:{uid}) 到当前会话监控列表{at_all_tip}")

        except Exception as e:
            logger.error(f"添加监控失败: {e}")
            yield event.plain_result("❌ 添加监控失败，请稍后重试")

    @filter.command("批量添加监控")
    async def batch_add_monitor(self, event: AstrMessageEvent):
        """批量添加UP主监控"""
        try:
            args = event.message_str.strip().split()
            if len(args) < 2:
                yield event.plain_result("❌ 使用方法: /批量添加监控 <UID1> <UID2> [at_all]\n例如: /批量添加监控 123456 789012")
                return

            at_all = "at_all" in args
            uids = [a for a in args[1:] if a.isdigit()]
            if not uids:
                yield event.plain_result("❌ 未找到有效的UID")
                return

            origin = event.unified_msg_origin
            origin_uids = self.monitored_uids.get(origin, {})
            added = []
            skipped = []
            failed = []

            for uid in uids:
                if uid in origin_uids:
                    skipped.append(uid)
                    continue
                if len(origin_uids) + len(added) >= self.max_monitors:
                    failed.append(f"{uid}(达上限)")
                    continue

                status_info = await self.get_live_status(uid)
                if not status_info.get("uname"):
                    failed.append(f"{uid}(未找到)")
                    continue

                if origin not in self.monitored_uids:
                    self.monitored_uids[origin] = {}
                self.monitored_uids[origin][uid] = {
                    "uname": status_info.get("uname", ""),
                    "room_id": status_info.get("room_id", 0),
                    "added_by": event.get_sender_name(),
                    "added_time": asyncio.get_running_loop().time(),
                    "at_all": at_all
                }
                # 修复：按会话隔离的缓存
                if origin not in self.live_status_cache:
                    self.live_status_cache[origin] = {}
                self.live_status_cache[origin][uid] = status_info["live_status"]
                added.append(f"{status_info.get('uname', '')}(UID:{uid})")

            await self.save_config()

            parts = []
            if added:
                parts.append(f"✅ 已添加: {', '.join(added)}")
            if skipped:
                parts.append(f"⏭ 已跳过(重复): {', '.join(skipped)}")
            if failed:
                parts.append(f"❌ 失败: {', '.join(failed)}")
            yield event.plain_result("\n".join(parts) if parts else "没有可处理的UID")

        except Exception as e:
            logger.error(f"批量添加监控失败: {e}")
            yield event.plain_result("❌ 批量添加监控失败，请稍后重试")

    @filter.command("移除监控")
    async def remove_monitor(self, event: AstrMessageEvent):
        """移除UP主监控"""
        try:
            args = event.message_str.strip().split()
            if len(args) < 2:
                yield event.plain_result("❌ 使用方法: /移除监控 <UID>\n例如: /移除监控 123456")
                return

            uid = args[1]
            if not uid.isdigit():
                yield event.plain_result("❌ UID必须是数字")
                return

            origin = event.unified_msg_origin
            origin_uids = self.monitored_uids.get(origin, {})

            if uid in origin_uids:
                del self.monitored_uids[origin][uid]
                # 如果该会话没有订阅了，清理空字典
                if not self.monitored_uids[origin]:
                    del self.monitored_uids[origin]
                # 注意：不清理live_status_cache，因为其他会话可能还在用
                await self.save_config()
                yield event.plain_result(f"✅ 已移除UID {uid} 的监控")
            else:
                yield event.plain_result(f"❌ 当前会话中UID {uid} 不在监控列表中")

        except Exception as e:
            logger.error(f"移除监控失败: {e}")
            yield event.plain_result("❌ 移除监控失败，请稍后重试")

    @filter.command("批量移除监控")
    async def batch_remove_monitor(self, event: AstrMessageEvent):
        """批量移除UP主监控"""
        try:
            args = event.message_str.strip().split()
            if len(args) < 2:
                yield event.plain_result("❌ 使用方法: /批量移除监控 <UID1> <UID2>\n例如: /批量移除监控 123456 789012")
                return

            uids = [a for a in args[1:] if a.isdigit()]
            if not uids:
                yield event.plain_result("❌ 未找到有效的UID")
                return

            origin = event.unified_msg_origin
            origin_uids = self.monitored_uids.get(origin, {})
            removed = []
            not_found = []

            for uid in uids:
                if uid in origin_uids:
                    del self.monitored_uids[origin][uid]
                    removed.append(uid)
                else:
                    not_found.append(uid)

            # 清理空字典
            if origin in self.monitored_uids and not self.monitored_uids[origin]:
                del self.monitored_uids[origin]

            await self.save_config()

            parts = []
            if removed:
                parts.append(f"✅ 已移除: {', '.join(removed)}")
            if not_found:
                parts.append(f"❌ 未找到: {', '.join(not_found)}")
            yield event.plain_result("\n".join(parts) if parts else "没有可处理的UID")

        except Exception as e:
            logger.error(f"批量移除监控失败: {e}")
            yield event.plain_result("❌ 批量移除监控失败，请稍后重试")

    @filter.command("监控列表")
    async def list_monitors(self, event: AstrMessageEvent):
        """查看当前会话的监控列表"""
        try:
            origin = event.unified_msg_origin
            origin_uids = self._get_current_origin_monitors(origin)

            if not origin_uids:
                yield event.plain_result("📝 当前会话没有监控任何UP主")
                return

            # 一次批量查询，避免逐个 UID 发请求
            status_map = await self.get_live_status_batch(list(origin_uids.keys())) or {}

            message = "📝 当前会话监控列表:\n"
            for uid, info in origin_uids.items():
                status_info = status_map.get(uid) or {}
                uname = info.get("uname") or status_info.get("uname") or "未知UP主"
                live_status = "🔴 直播中" if status_info.get("live_status") == 1 else "⚫ 未开播"
                at_all_tip = " 📢@all" if info.get("at_all") else ""
                message += f"• {uname}(UID:{uid}) - {live_status}{at_all_tip}\n"

            yield event.plain_result(message.strip())

        except Exception as e:
            logger.error(f"获取监控列表失败: {e}")
            yield event.plain_result("❌ 获取监控列表失败，请稍后重试")

    @filter.command("检查直播")
    async def check_live(self, event: AstrMessageEvent):
        """手动检查指定UP主的直播状态"""
        try:
            args = event.message_str.strip().split()
            if len(args) < 2:
                yield event.plain_result("❌ 使用方法: /检查直播 <UID>\n例如: /检查直播 123456")
                return

            uid = args[1]
            if not uid.isdigit():
                yield event.plain_result("❌ UID必须是数字")
                return

            status_info = await self.get_live_status(uid)
            if not status_info.get("uname"):
                yield event.plain_result(f"❌ 未找到UID为 {uid} 的UP主")
                return

            uname = status_info.get("uname", "未知UP主")
            live_status = status_info.get("live_status", 0)

            if live_status == 1:
                title = status_info.get("title", "无标题")
                room_id = status_info.get("room_id", 0)
                cover = status_info.get("cover", "")
                message = f"🔴 {uname} 正在直播\n"
                message += f"📺 直播标题: {title}\n"
                message += f"🔗 直播间: https://live.bilibili.com/{room_id}"
                if cover:
                    yield event.make_result().message(message).url_image(cover)
                    return
            else:
                message = f"⚫ {uname} 当前未开播"

            yield event.plain_result(message)

        except Exception as e:
            logger.error(f"检查直播状态失败: {e}")
            yield event.plain_result("❌ 检查直播状态失败，请稍后重试")

    # ------------------------------------------------------------------
    # YouTube 命令
    # ------------------------------------------------------------------

    @filter.command("添加youtube")
    async def add_youtube_monitor(self, event: AstrMessageEvent):
        """添加 YouTube 频道监控"""
        try:
            args = event.message_str.strip().split()
            if len(args) < 2:
                yield event.plain_result(
                    "❌ 使用方法: /添加youtube <频道> [at_all]\n"
                    "频道可填 @handle、频道ID(UC开头)、或完整链接\n"
                    "例如: /添加youtube @MrBeast"
                )
                return

            if not self.youtube_enabled:
                yield event.plain_result(
                    "❌ YouTube 监控未启用，请先在插件配置中打开 `youtube_enabled`"
                )
                return

            query = args[1]
            at_all = "at_all" in args
            parsed = parse_channel_query(query)
            if not parsed:
                yield event.plain_result(
                    "❌ 无法识别的频道格式，请填写 @handle、UC开头的频道ID或完整链接"
                )
                return

            await self.ensure_session()
            channel = await fetch_channel_info(
                self.session, query, proxy=self.youtube_proxy
            )
            if not channel:
                yield event.plain_result(
                    f"❌ 未找到频道 {query}\n"
                    "（若服务器无法访问 YouTube，请在插件配置中设置 `youtube_proxy`）"
                )
                return

            key = channel_key(channel)
            origin = event.unified_msg_origin
            origin_channels = self.youtube_monitors.get(origin, {})
            if key in origin_channels:
                yield event.plain_result(f"❌ 当前会话已订阅该频道: {channel.get('name', key)}")
                return
            if len(origin_channels) >= self.max_monitors:
                yield event.plain_result(f"❌ 当前会话监控数量已达上限({self.max_monitors})")
                return

            if origin not in self.youtube_monitors:
                self.youtube_monitors[origin] = {}
            self.youtube_monitors[origin][key] = {
                "name": channel.get("name", ""),
                "avatar": channel.get("avatar", ""),
                "channel_id": channel.get("channel_id", ""),
                "path": channel.get("path", ""),
                "url": f"https://www.youtube.com{channel.get('path', '')}",
                "added_by": event.get_sender_name(),
                "added_time": asyncio.get_running_loop().time(),
                "at_all": at_all,
            }

            # 初始化缓存为当前真实状态，避免添加时正在直播被立刻推一条开播通知
            try:
                current = await fetch_youtube_live_status(
                    self.session,
                    channel,
                    proxy=self.youtube_proxy,
                )
                if current is not None:
                    self.youtube_status_cache.setdefault(origin, {})[key] = bool(
                        current.get("is_live")
                    )
            except Exception as e:
                logger.warning(f"初始化YouTube状态缓存失败: {e}")

            await self.save_config()

            at_all_tip = "（开播时@全体成员）" if at_all else ""
            yield event.plain_result(
                f"✅ 已添加 YouTube 频道 {channel.get('name', key)} 到当前会话监控列表{at_all_tip}"
            )

        except Exception as e:
            logger.error(f"添加YouTube监控失败: {e}")
            yield event.plain_result("❌ 添加YouTube监控失败，请稍后重试")

    @filter.command("移除youtube")
    async def remove_youtube_monitor(self, event: AstrMessageEvent):
        """移除 YouTube 频道监控"""
        try:
            args = event.message_str.strip().split()
            if len(args) < 2:
                yield event.plain_result("❌ 使用方法: /移除youtube <频道>")
                return

            origin = event.unified_msg_origin
            origin_channels = self.youtube_monitors.get(origin, {})
            if not origin_channels:
                yield event.plain_result("❌ 当前会话没有订阅任何 YouTube 频道")
                return

            query = args[1]
            key = None
            parsed = parse_channel_query(query)
            if parsed:
                key = channel_key(parsed)
            if not key or key not in origin_channels:
                # 退化为按频道名 / 路径模糊匹配
                lowered = query.lower().lstrip("@")
                for k, info in origin_channels.items():
                    if (
                        k.lower() == query.lower()
                        or lowered in (info.get("name") or "").lower()
                        or (info.get("path") or "").lower().strip("/") == lowered
                    ):
                        key = k
                        break
            if not key or key not in origin_channels:
                yield event.plain_result(f"❌ 当前会话未订阅 {query}")
                return

            name = origin_channels[key].get("name") or key
            del self.youtube_monitors[origin][key]
            if not self.youtube_monitors[origin]:
                del self.youtube_monitors[origin]
            self.youtube_status_cache.get(origin, {}).pop(key, None)
            await self.save_config()
            yield event.plain_result(f"✅ 已移除 YouTube 频道 {name} 的监控")

        except Exception as e:
            logger.error(f"移除YouTube监控失败: {e}")
            yield event.plain_result("❌ 移除YouTube监控失败，请稍后重试")

    @filter.command("youtube列表")
    async def list_youtube_monitors(self, event: AstrMessageEvent):
        """查看当前会话的 YouTube 订阅"""
        try:
            origin = event.unified_msg_origin
            origin_channels = self.youtube_monitors.get(origin, {})
            if not origin_channels:
                yield event.plain_result("📝 当前会话没有订阅任何 YouTube 频道")
                return

            message = "📝 当前会话 YouTube 订阅:\n"
            for key, info in origin_channels.items():
                is_live = self.youtube_status_cache.get(origin, {}).get(key)
                status = "🔴 直播中" if is_live else ("⚫ 未开播" if is_live is False else "❔ 未知")
                at_all_tip = " 📢@all" if info.get("at_all") else ""
                name = info.get("name") or key
                url = info.get("url", "")
                message += f"• {name} - {status}{at_all_tip}\n  {url}\n"

            yield event.plain_result(message.strip())

        except Exception as e:
            logger.error(f"获取YouTube列表失败: {e}")
            yield event.plain_result("❌ 获取YouTube列表失败，请稍后重试")

    @filter.command("检查youtube")
    async def check_youtube_live(self, event: AstrMessageEvent):
        """手动检查 YouTube 频道直播状态"""
        try:
            args = event.message_str.strip().split()
            if len(args) < 2:
                yield event.plain_result("❌ 使用方法: /检查youtube <频道>")
                return

            parsed = parse_channel_query(args[1])
            if not parsed:
                yield event.plain_result("❌ 无法识别的频道格式")
                return

            await self.ensure_session()
            channel = await fetch_channel_info(
                self.session, args[1], proxy=self.youtube_proxy
            )
            if not channel:
                yield event.plain_result(f"❌ 未找到频道 {args[1]}")
                return

            live_info = await fetch_youtube_live_status(
                self.session,
                channel,
                proxy=self.youtube_proxy,
                api_key=self.youtube_api_key,
            )
            if live_info is None:
                yield event.plain_result("❌ 查询失败，请检查网络或代理配置")
                return

            name = channel.get("name") or args[1]
            if live_info.get("is_live"):
                title = live_info.get("title") or "无标题"
                url = live_info.get("url") or channel_url_for(channel)
                message = f"🔴 {name} 正在YouTube直播\n📺 直播标题: {title}\n🔗 {url}"
                thumbnail = live_info.get("thumbnail", "")
                if thumbnail:
                    yield event.make_result().message(message).url_image(thumbnail)
                    return
            else:
                message = f"⚫ {name} 当前未在YouTube直播"

            yield event.plain_result(message)

        except Exception as e:
            logger.error(f"检查YouTube直播状态失败: {e}")
            yield event.plain_result("❌ 检查YouTube直播状态失败，请稍后重试")

    async def _cleanup_resources(self):
        """清理插件资源"""
        try:
            for task_attr in ("monitor_task", "youtube_task"):
                task = getattr(self, task_attr, None)
                if task and not task.done():
                    task.cancel()
                    try:
                        await task
                    except asyncio.CancelledError:
                        pass
                    except Exception as e:
                        logger.error(f"取消监控任务时出错: {e}")
                    finally:
                        setattr(self, task_attr, None)

            init_task = getattr(self, "_init_task", None)
            if init_task and not init_task.done() and init_task is not asyncio.current_task():
                init_task.cancel()

            if self.session and not self.session.closed:
                await self.session.close()
                self.session = None

        except Exception as e:
             logger.error(f"清理资源时出错: {e}")

    def get_plugin_status(self) -> Dict:
        """获取插件运行状态"""
        return {
            "session_active": bool(self.session and not self.session.closed),
            "monitor_task_running": bool(self.monitor_task and not self.monitor_task.done()),
            "youtube_task_running": bool(self.youtube_task and not self.youtube_task.done()),
            "monitored_count": self._count_total_monitors(),
            "youtube_count": self._count_total_youtube(),
            "session_count": len(self.monitored_uids),
            "youtube_session_count": len(self.youtube_monitors),
            "config_file_exists": os.path.exists(self.config_file)
        }

    @filter.command("插件状态")
    async def plugin_status(self, event: AstrMessageEvent):
        """查看插件运行状态"""
        try:
            status = self.get_plugin_status()

            message = "🔧 插件运行状态:\n"
            message += f"• HTTP会话: {'✅ 正常' if status['session_active'] else '❌ 异常'}\n"
            message += f"• B站监控任务: {'✅ 运行中' if status['monitor_task_running'] else '❌ 已停止'}\n"
            message += f"• YouTube监控: {'✅ 运行中' if status['youtube_task_running'] else ('⏸ 未启用' if not self.youtube_enabled else '❌ 已停止')}\n"
            message += f"• B站监控数量: {status['monitored_count']} 个UP主\n"
            message += f"• 订阅会话数: {status['session_count']} 个\n"
            message += f"• YouTube订阅: {status['youtube_count']} 个频道 / {status['youtube_session_count']} 个会话\n"
            message += f"• 配置文件: {'✅ 存在' if status['config_file_exists'] else '❌ 缺失'}"

            yield event.plain_result(message)

        except Exception as e:
            logger.error(f"获取插件状态失败: {e}")
            yield event.plain_result("❌ 获取插件状态失败")

    @filter.command("开启通知")
    async def enable_notify_cmd(self, event: AstrMessageEvent):
        try:
            self.enable_notifications = True
            await self.save_config()
            yield event.plain_result("✅ 已开启开播通知与B站关播通知")
        except Exception as e:
            logger.error(f"开启通知失败: {e}")
            yield event.plain_result("❌ 开启通知失败")

    @filter.command("关闭通知")
    async def disable_notify_cmd(self, event: AstrMessageEvent):
        try:
            self.enable_notifications = False
            await self.save_config()
            yield event.plain_result("✅ 已关闭所有通知")
        except Exception as e:
            logger.error(f"关闭通知失败: {e}")
            yield event.plain_result("❌ 关闭通知失败")

    @filter.command("开启关播通知")
    async def enable_end_notify_cmd(self, event: AstrMessageEvent):
        try:
            self.enable_end_notifications = True
            await self.save_config()
            yield event.plain_result("✅ 已开启B站关播通知")
        except Exception as e:
            logger.error(f"开启关播通知失败: {e}")
            yield event.plain_result("❌ 开启关播通知失败")

    @filter.command("关闭关播通知")
    async def disable_end_notify_cmd(self, event: AstrMessageEvent):
        try:
            self.enable_end_notifications = False
            await self.save_config()
            yield event.plain_result("✅ 已关闭B站关播通知")
        except Exception as e:
            logger.error(f"关闭关播通知失败: {e}")
            yield event.plain_result("❌ 关闭关播通知失败")

    async def terminate(self):
        """插件销毁方法"""
        try:
            logger.info("正在停止B站开播监测插件...")

            if hasattr(self, "monitored_uids") or hasattr(self, "youtube_monitors"):
                await self.save_config()
                logger.info("监控配置已保存")

            await self._cleanup_resources()

            logger.info("B站开播监测插件已完全停止")

        except Exception as e:
            logger.error(f"插件销毁时出错: {e}")
            try:
                await self._cleanup_resources()
            except Exception as cleanup_error:
                logger.error(f"强制清理资源时出错: {cleanup_error}")


def _is_old_format(data: Dict) -> bool:
    """检测是否为旧版数据格式（顶层key是UID数字）"""
    if not data:
        return False
    sample_key = next(iter(data))
    # 旧格式: key是UID数字，value包含 unified_msg_origin 字段
    if sample_key.isdigit() and isinstance(data[sample_key], dict):
        return "unified_msg_origin" in data[sample_key]
    return False


def _migrate_old_format(old_data: Dict) -> Dict[str, Dict[str, Dict]]:
    """将旧格式迁移到新格式: {uid: {.., unified_msg_origin}} -> {origin: {uid: {..}}}"""
    new_data: Dict[str, Dict[str, Dict]] = {}
    for uid, info in old_data.items():
        origin = info.pop("unified_msg_origin", "unknown")
        if origin not in new_data:
            new_data[origin] = {}
        # 确保不含旧字段
        info.pop("unified_msg_origin", None)
        info.setdefault("at_all", False)
        new_data[origin][uid] = info
    return new_data
