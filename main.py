"""QQ 官方机器人：引用一条消息并发送 /撤回，由群管理员机器人撤回该消息。

实现要点：
1. 缓存每条入群消息的 ``msg_idx`` -> ``message_id`` 映射。QQ 官方引用事件给的是
   引用索引（``ref_msg_idx`` / ``msg_elements[0].msg_idx``），不是可直接撤回的
   ``d.id``，因此需要这个映射。入站缓存挂在适配器解析入口上，普通群消息即使没有
   唤醒机器人也能被缓存；索引格式对不上时再按“同群 + 同发送人 + 同文本”兜底。
2. 机器人自己发送的消息没有入群事件可缓存，所以包装 QQ 官方发送入口
   （``_send_with_markdown_fallback`` / ``post_group_message``），从发送响应里的
   ``ext_info.ref_idx`` 建立同样的映射。
3. 收到 ``/撤回`` 后解析引用，调用
   ``DELETE /v2/groups/{group_openid}/messages/{message_id}``。
"""

from __future__ import annotations

import asyncio
import inspect
import json
import re
import sqlite3
import time
from pathlib import Path
from typing import Any
from urllib.parse import quote

import aiohttp
from aiohttp import ClientTimeout
from botpy.http import Route

from astrbot.api import AstrBotConfig, logger
from astrbot.api.event import AstrMessageEvent, filter
from astrbot.api.message_components import Reply
from astrbot.api.star import Context, Star, StarTools

PLUGIN_NAME = "astrbot_plugin_qq_recall_by_quote"

QQ_PLATFORM_NAMES = {"qq_official", "qq_official_webhook"}
_INDEX_PREFIXES = ("REFIDX", "TMP_")
_PATCH_ATTR = "_qq_recall_by_quote_original_post_group_message"
_QQ_SEND_PLUGIN_ATTR = "_qq_recall_by_quote_plugin"
_QQ_SEND_ORIGINAL_ATTR = "_qq_recall_by_quote_original_send"
_QQ_IN_PLUGIN_ATTR = "_qq_recall_by_quote_inbound_plugin"
_QQ_IN_ORIGINAL_ATTR = "_qq_recall_by_quote_inbound_original"


def _group_from_send_func(send_func: Any) -> str:
    """从 AstrBot 发送 lambda 的闭包里尽量取出 group_openid。

    ``_post_send`` 的 send_func 形如::

        lambda retry_payload: self.bot.api.post_group_message(
            group_openid=source.group_openid, **retry_payload
        )

    因此闭包里通常能找到 ``source``（带 ``group_openid``）或 ``session``
    （``session_id`` 即 group_openid）。取不到时返回空字符串，调用方仍会把
    映射写入全局引用缓存，只是少一层按群隔离。
    """
    try:
        code = getattr(send_func, "__code__", None)
        closure = getattr(send_func, "__closure__", None)
        if code is None or not closure:
            return ""
        for cell in closure:
            try:
                value = cell.cell_contents
            except ValueError:
                continue

            group_openid = getattr(value, "group_openid", None)
            if group_openid:
                return str(group_openid)

            session_id = getattr(value, "session_id", None)
            if session_id:
                return str(session_id)

            message_obj = getattr(value, "message_obj", None)
            if message_obj is not None:
                group_id = getattr(message_obj, "group_id", None)
                if group_id:
                    return str(group_id)

            group_obj = getattr(value, "group", None)
            if group_obj is not None:
                group_id = getattr(group_obj, "group_id", None)
                if group_id:
                    return str(group_id)
    except Exception:
        return ""
    return ""


class QQBotRoute(Route):
    """QQ OpenAPI 新域名（2026-08 起）。

    旧版 qq-botpy 的 ``Route.DOMAIN`` 仍然是 ``api.sgroup.qq.com``。这里保留一个
    新域名 Route，删除失败时作为回退。
    """

    DOMAIN = "api.bot.qq.com"
    SANDBOX_DOMAIN = "sandbox.api.bot.qq.com"


class QQApiError(RuntimeError):
    """QQ OpenAPI 返回非 2xx 时抛出，带错误码和可读提示。"""

    _MESSAGES = {
        40061001: "请求参数无效（请检查请求参数格式/消息 ID）",
        40061002: "请求参数 msgid 无效",
        40062003: "无操作权限（机器人不是群管理员，或目标不是普通成员/机器人自己的消息）",
        40064004: "已超出消息撤回时限（消息发送超过 2 分钟后不可撤回）",
        40064009: "操作失败，消息已被其他成员撤回",
        40064010: "操作失败，消息已被本机器人撤回，无法重复操作",
        50065001: "消息撤回失败，请稍后重试",
    }

    def __init__(self, status: int, body: str) -> None:
        self.status = status
        self.body = body
        self.code: int | None = None
        self.raw_message = ""
        message = (body or "").strip()

        try:
            data = json.loads(body)
        except (TypeError, ValueError):
            data = None
        if isinstance(data, dict):
            raw_code = (
                data.get("code")
                or data.get("err_code")
                or data.get("error_code")
            )
            try:
                self.code = int(raw_code) if raw_code is not None else None
            except (TypeError, ValueError):
                self.code = None
            message = str(
                data.get("message") or data.get("msg") or message or ""
            ).strip()
        self.raw_message = message

        friendly = self._MESSAGES.get(self.code or -1)
        if friendly:
            self.reason = friendly
            text = f"{friendly}（错误码 {self.code}）"
        elif message:
            self.reason = message[:200]
            text = f"HTTP {status}：{self.reason}"
        else:
            self.reason = f"HTTP {status}"
            text = self.reason
        super().__init__(text)


def _as_dict(value: Any) -> dict[str, Any]:
    return value if isinstance(value, dict) else {}


def _raw_payload(event: AstrMessageEvent) -> dict[str, Any]:
    """取 QQ 事件的原始 payload。

    AstrBot 的 QQ 官方适配器会把完整 payload 放在 ``raw_message.raw_data``。
    """
    raw = getattr(event.message_obj, "raw_message", None)
    data = getattr(raw, "raw_data", None)
    if isinstance(data, dict):
        return data
    if isinstance(raw, dict):
        return raw
    return {}


def _ext_map(raw: dict[str, Any]) -> dict[str, str]:
    """把 ``message_scene.ext`` 的 ``key=value`` 列表转成字典。"""
    scene = _as_dict(raw.get("message_scene"))
    ext = scene.get("ext")
    result: dict[str, str] = {}
    if not isinstance(ext, list):
        return result
    for item in ext:
        if not isinstance(item, str):
            continue
        key, separator, value = item.partition("=")
        if separator:
            result[key.strip()] = value.strip()
    return result


def _extract_inner_quote(raw: dict[str, Any]) -> str:
    """提取“这条消息自己引用了什么”。

    用于引用一条“引用回复消息”时，通过内层引用内容定位到这条回复消息。
    """
    try:
        if int(raw.get("message_type") or 0) != 103:
            return ""
    except (TypeError, ValueError):
        return ""
    elements = raw.get("msg_elements")
    if isinstance(elements, list) and elements:
        return str(_as_dict(elements[0]).get("content") or "").strip()
    return ""


def _collect_alt_indices(raw: dict[str, Any]) -> list[str]:
    """收集能标识“当前消息本身”的嵌套索引/ID。

    注意：不能把 ``message_scene.ext.ref_msg_idx`` 或引用消息的
    ``msg_elements[*].msg_idx`` 当成当前消息的索引，否则会把“引用它的那条
    消息”（例如 /撤回 指令本身）误当成被引用消息。
    """
    values: set[str] = set()
    ext = _ext_map(raw)
    own_idx = ext.get("msg_idx", "")
    if own_idx:
        values.add(str(own_idx))

    try:
        is_quote_message = int(raw.get("message_type") or 0) == 103
    except (TypeError, ValueError):
        is_quote_message = False
    if is_quote_message:
        # 引用消息的 msg_elements 描述的是被引用的消息，不是当前消息。
        return list(values)

    def walk(elements: Any) -> None:
        if not isinstance(elements, list):
            return
        for element in elements:
            if not isinstance(element, dict):
                continue
            for key in ("msg_idx", "id", "message_id"):
                value = element.get(key)
                if value:
                    values.add(str(value))
            walk(element.get("msg_elements"))

    walk(raw.get("msg_elements"))
    return list(values)


def _quoted_author_is_bot(raw: dict[str, Any]) -> bool:
    """判断引用事件里被引用的消息是不是机器人发的。"""
    elements = raw.get("msg_elements")
    if not isinstance(elements, list) or not elements:
        return False
    author = _as_dict(_as_dict(elements[0]).get("author"))
    return bool(author.get("bot"))


def _looks_like_chat_record(raw: dict[str, Any]) -> bool:
    """判断引用的是不是真正的多消息聊天记录/合并转发。

    单条消息的引用回复也可能被 QQ 渲染成 ``=== 消息 1 ===`` 的记录格式，
    这种仍然可以通过内容/关联引用来定位，不应直接判定为不支持。
    """
    elements = raw.get("msg_elements")
    if not isinstance(elements, list) or not elements:
        return False
    content = str(_as_dict(elements[0]).get("content") or "")
    if "=== 消息 2 ===" in content or re.search(
        r"===\s*消息\s*2\s*===", content
    ):
        return True
    ref_idx = _ext_map(raw).get("ref_msg_idx", "")
    if ref_idx.upper().startswith("TMP_") and "=== 消息 1 ===" not in content:
        return True
    return False


def _parse_record_quote(content: str) -> tuple[str, str, bool]:
    """解析 QQ 记录格式的引用。

    返回 ``(外层消息内容, 关联引用内容, 是否多消息记录)``。
    例如::

        === 消息 1 ===
        [消息内容] 嗷
        [消息类型] 引用消息
        [关联消息]
        --- 第1条 ---
            [消息内容] 解释一下...
            [消息类型] 引用消息
    """
    text = content or ""
    if "=== 消息" not in text:
        return "", "", False
    if re.search(r"===\s*消息\s*2\s*===", text):
        return "", "", True

    outer = ""
    inner = ""
    outer_match = re.search(
        r"===\s*消息\s*1\s*===\s*\[消息内容\]\s*(.*?)\s*\[消息类型\]",
        text,
        re.S,
    )
    if outer_match:
        outer = outer_match.group(1).strip()
    inner_match = re.search(
        r"---\s*第1条\s*---\s*\[消息内容\]\s*(.*?)\s*\[消息类型\]",
        text,
        re.S,
    )
    if inner_match:
        inner = inner_match.group(1).strip()
    # 有多条关联消息时内容不唯一，不再用关联内容兜底。
    if re.search(r"---\s*第2条\s*---", text):
        inner = ""
    return outer, inner, False


def _parse_record_items(content: str) -> list[str]:
    """提取记录格式里每一条的内层消息内容，用于匹配合并转发消息。"""
    text = content or ""
    items = re.findall(
        r"---\s*第\d+条\s*---\s*\[消息内容\]\s*(.*?)\s*\[发送者\]",
        text,
        re.S,
    )
    return [" ".join(item.split()) for item in items if item.strip()]


def _compact_attachments(raw: dict[str, Any]) -> list[dict[str, Any]]:
    """提取用于匹配的附件稳定字段（不保存会过期的 URL）。"""
    result: list[dict[str, Any]] = []
    attachments = raw.get("attachments")
    if not isinstance(attachments, list):
        return result
    for item in attachments:
        if not isinstance(item, dict):
            continue
        compact = {
            key: item.get(key)
            for key in (
                "content_type",
                "filename",
                "size",
                "width",
                "height",
            )
            if item.get(key) not in (None, "")
        }
        if compact:
            result.append(compact)
    return result


def _attachment_signatures(
    attachments: list[dict[str, Any]],
) -> set[tuple[Any, ...]]:
    """生成附件匹配签名，优先级从强到弱。"""
    signatures: set[tuple[Any, ...]] = set()
    for item in attachments:
        if not isinstance(item, dict):
            continue
        filename = str(item.get("filename") or "").strip()
        content_type = str(item.get("content_type") or "").strip()
        size = item.get("size")
        width = item.get("width")
        height = item.get("height")
        if filename:
            signatures.add(("filename", filename, size))
        if content_type and width and height:
            signatures.add(("dims", content_type, width, height, size))
        if content_type and size:
            signatures.add(("type_size", content_type, size))
    return signatures



class QQRecallByQuotePlugin(Star):
    """引用消息 + /撤回。"""

    def __init__(self, context: Context, config: AstrBotConfig | None = None) -> None:
        super().__init__(context)
        self.config = config or {}
        # (group_openid, ref_idx) -> (message_id, expire_monotonic)
        self._cache: dict[tuple[str, str], tuple[str, float]] = {}
        # ref_idx / message_id -> (message_id, expire_monotonic)
        self._sent_ids: dict[str, tuple[str, float]] = {}
        # group_openid -> 最近的入站消息（用于索引对不上时按内容兜底）
        self._recent_inbound: dict[str, list[dict[str, Any]]] = {}
        self._patched_apis: list[Any] = []
        self._qq_event_patch: tuple[Any, Any, bool] | None = None
        self._qq_inbound_patch: tuple[Any, Any, bool] | None = None
        self._db: sqlite3.Connection | None = None
        self._db_writes = 0
        self._init_db()

    async def initialize(self) -> None:
        """插件启用后安装出入站消息缓存钩子。"""
        self._install_qq_inbound_patch()
        self._install_qq_event_patch()
        self._patch_platform_clients()

    async def terminate(self) -> None:
        """插件卸载时恢复被包装的方法。"""
        self._uninstall_qq_inbound_patch()
        self._uninstall_qq_event_patch()
        self._unpatch_platform_clients()
        if self._db is not None:
            try:
                self._db.close()
            except Exception:
                logger.debug(
                    "[%s] 关闭消息缓存数据库失败", PLUGIN_NAME, exc_info=True
                )
            self._db = None

    # ------------------------------------------------------------------
    # 引用索引缓存
    # ------------------------------------------------------------------

    def _ttl(self) -> int:
        try:
            ttl = int(self.config.get("cache_ttl_seconds", 604800))
        except (TypeError, ValueError):
            ttl = 604800
        # 缓存只用于找回消息 ID，不是撤回时限。旧配置里的 180/600 秒会让
        # 稍微久一点的消息直接“找不到 ID”，这里强制至少保留 1 天。
        return max(86400, min(ttl, 2592000))

    def _init_db(self) -> None:
        """打开 SQLite 消息缓存，插件重启后仍能找回旧消息 ID。"""
        try:
            data_dir = Path(StarTools.get_data_dir(PLUGIN_NAME))
            data_dir.mkdir(parents=True, exist_ok=True)
            db_path = data_dir / "messages.db"
            self._db = sqlite3.connect(
                str(db_path), check_same_thread=False, timeout=5
            )
            self._db.execute("PRAGMA journal_mode=WAL")
            self._db.execute("PRAGMA synchronous=NORMAL")
            self._db.execute(
                """
                CREATE TABLE IF NOT EXISTS messages (
                    group_openid TEXT NOT NULL,
                    message_id TEXT NOT NULL,
                    msg_idx TEXT,
                    sender TEXT,
                    content TEXT,
                    raw_content TEXT,
                    inner_quote TEXT,
                    alt_indices TEXT,
                    message_type TEXT,
                    qq_timestamp TEXT,
                    attachments TEXT,
                    created_at REAL NOT NULL,
                    PRIMARY KEY (group_openid, message_id)
                )
                """
            )
            # 旧版本数据库没有 inner_quote 列，自动迁移。
            columns = {
                row[1]
                for row in self._db.execute("PRAGMA table_info(messages)")
            }
            if "inner_quote" not in columns:
                self._db.execute(
                    "ALTER TABLE messages ADD COLUMN inner_quote TEXT"
                )
            if "alt_indices" not in columns:
                self._db.execute(
                    "ALTER TABLE messages ADD COLUMN alt_indices TEXT"
                )
            self._db.execute(
                "CREATE INDEX IF NOT EXISTS idx_messages_idx "
                "ON messages(group_openid, msg_idx)"
            )
            self._db.execute(
                "CREATE INDEX IF NOT EXISTS idx_messages_time "
                "ON messages(created_at)"
            )
            self._db.execute(
                """
                CREATE TABLE IF NOT EXISTS sent_refs (
                    ref_idx TEXT NOT NULL,
                    message_id TEXT NOT NULL,
                    group_openid TEXT,
                    created_at REAL NOT NULL,
                    PRIMARY KEY (ref_idx, message_id)
                )
                """
            )
            self._db.execute(
                "CREATE INDEX IF NOT EXISTS idx_sent_refs_time "
                "ON sent_refs(created_at)"
            )
            self._db.commit()
            self._load_from_db()
            self._cleanup_db()
            logger.info("[%s] 消息缓存数据库已就绪：%s", PLUGIN_NAME, db_path)
        except Exception:
            logger.exception(
                "[%s] 初始化消息缓存数据库失败，将只使用内存缓存",
                PLUGIN_NAME,
            )
            if self._db is not None:
                try:
                    self._db.close()
                except Exception:
                    pass
            self._db = None

    def _load_from_db(self) -> None:
        if self._db is None:
            return
        cutoff_wall = time.time() - self._ttl()
        rows = self._db.execute(
            """
            SELECT * FROM (
                SELECT group_openid, message_id, msg_idx, sender, content,
                       raw_content, inner_quote, alt_indices, message_type,
                       qq_timestamp, attachments, created_at
                FROM messages
                WHERE created_at >= ?
                ORDER BY created_at DESC
                LIMIT 20000
            )
            ORDER BY created_at ASC
            """,
            (cutoff_wall,),
        ).fetchall()
        now_mono = time.monotonic()
        now_wall = time.time()
        loaded = 0
        for row in rows:
            (
                group_openid,
                message_id,
                msg_idx,
                sender,
                content,
                raw_content,
                inner_quote,
                alt_indices_json,
                message_type,
                qq_timestamp,
                attachments_json,
                created_wall,
            ) = row
            try:
                attachments = json.loads(attachments_json or "[]")
            except (TypeError, ValueError):
                attachments = []
            try:
                alt_indices = json.loads(alt_indices_json or "[]")
            except (TypeError, ValueError):
                alt_indices = []
            age = max(0.0, now_wall - float(created_wall or now_wall))
            created_mono = now_mono - age
            record = {
                "message_id": message_id,
                "msg_idx": msg_idx or "",
                "sender": sender or "",
                "content": content or "",
                "raw_content": raw_content or "",
                "inner_quote": inner_quote or "",
                "alt_indices": alt_indices
                if isinstance(alt_indices, list)
                else [],
                "attachments": attachments
                if isinstance(attachments, list)
                else [],
                "message_type": message_type,
                "timestamp": qq_timestamp or "",
                "created_at": created_mono,
                "expire_at": created_mono + self._ttl(),
            }
            records = self._recent_inbound.setdefault(group_openid, [])
            records.append(record)
            if len(records) > 5000:
                del records[: len(records) - 5000]
            if msg_idx:
                self._cache[(group_openid, msg_idx)] = (
                    message_id,
                    created_mono + self._ttl(),
                )
            loaded += 1

        sent_rows = self._db.execute(
            """
            SELECT * FROM (
                SELECT ref_idx, message_id, group_openid, created_at
                FROM sent_refs
                WHERE created_at >= ?
                ORDER BY created_at DESC
                LIMIT 20000
            )
            ORDER BY created_at ASC
            """,
            (cutoff_wall,),
        ).fetchall()
        for ref_idx, message_id, group_openid, created_wall in sent_rows:
            age = max(0.0, now_wall - float(created_wall or now_wall))
            created_mono = now_mono - age
            expire_at = created_mono + self._ttl()
            if ref_idx:
                self._sent_ids[str(ref_idx)] = (str(message_id), expire_at)
            self._sent_ids[str(message_id)] = (str(message_id), expire_at)
            if group_openid and ref_idx:
                self._cache[(str(group_openid), str(ref_idx))] = (
                    str(message_id),
                    expire_at,
                )
            loaded += 1

        logger.info("[%s] 从数据库恢复 %d 条消息缓存", PLUGIN_NAME, loaded)

    def _persist_message(
        self,
        group_openid: str,
        message_id: str,
        msg_idx: str,
        sender: str,
        content: str,
        raw_content: str,
        message_type: Any,
        timestamp: str,
        attachments: list[dict[str, Any]],
        inner_quote: str = "",
        alt_indices: list[str] | None = None,
    ) -> None:
        if self._db is None:
            return
        try:
            self._db.execute(
                """
                INSERT OR REPLACE INTO messages (
                    group_openid, message_id, msg_idx, sender, content,
                    raw_content, inner_quote, alt_indices, message_type,
                    qq_timestamp, attachments, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    group_openid,
                    message_id,
                    msg_idx,
                    sender,
                    content,
                    raw_content,
                    inner_quote,
                    json.dumps(alt_indices or [], ensure_ascii=False),
                    str(message_type) if message_type is not None else "",
                    timestamp,
                    json.dumps(attachments, ensure_ascii=False),
                    time.time(),
                ),
            )
            self._db.commit()
            self._db_writes += 1
            if self._db_writes % 200 == 0:
                self._cleanup_db()
        except Exception:
            logger.debug(
                "[%s] 写入消息缓存数据库失败", PLUGIN_NAME, exc_info=True
            )

    def _cleanup_db(self) -> None:
        if self._db is None:
            return
        try:
            cutoff_wall = time.time() - self._ttl()
            self._db.execute(
                "DELETE FROM messages WHERE created_at < ?", (cutoff_wall,)
            )
            self._db.execute(
                "DELETE FROM sent_refs WHERE created_at < ?", (cutoff_wall,)
            )
            self._db.commit()
        except Exception:
            logger.debug(
                "[%s] 清理消息缓存数据库失败", PLUGIN_NAME, exc_info=True
            )

    def _cache_put(self, group_openid: str, ref_idx: str, message_id: str) -> None:
        if not group_openid or not ref_idx or not message_id:
            return
        now = time.monotonic()
        self._cache[(group_openid, ref_idx)] = (
            message_id,
            now + self._ttl(),
        )
        if len(self._cache) > 20000:
            self._prune(now)
            while len(self._cache) > 20000:
                self._cache.pop(next(iter(self._cache)), None)

    def _prune(self, now: float) -> None:
        for key, (_, expire_at) in list(self._cache.items()):
            if expire_at <= now:
                self._cache.pop(key, None)

    def _cache_get(self, group_openid: str, ref_idx: str) -> str:
        key = (group_openid, ref_idx)
        item = self._cache.get(key)
        if not item:
            return ""
        message_id, expire_at = item
        if expire_at <= time.monotonic():
            self._cache.pop(key, None)
            return ""
        return message_id

    def _remember_inbound(self, event: AstrMessageEvent) -> None:
        raw = _raw_payload(event)
        group_openid = str(
            raw.get("group_openid") or event.get_group_id() or ""
        ).strip()
        message_id = str(
            getattr(event.message_obj, "message_id", "") or raw.get("id") or ""
        ).strip()
        msg_idx = _ext_map(raw).get("msg_idx", "")
        if group_openid and message_id and msg_idx:
            self._cache_put(group_openid, msg_idx, message_id)

        if not group_openid or not message_id:
            return

        author = _as_dict(raw.get("author"))
        sender = str(
            author.get("member_openid")
            or author.get("id")
            or author.get("user_openid")
            or ""
        ).strip()
        if not sender:
            try:
                sender = str(event.get_sender_id() or "").strip()
            except Exception:
                sender = ""
        content = str(
            getattr(event, "message_str", "") or raw.get("content") or ""
        ).strip()
        raw_content = str(raw.get("content") or "")
        attachments = _compact_attachments(raw)

        self._remember_recent(
            group_openid,
            message_id,
            msg_idx,
            sender,
            content,
            raw_content=raw_content,
            attachments=attachments,
            message_type=raw.get("message_type"),
            timestamp=str(raw.get("timestamp") or ""),
            inner_quote=_extract_inner_quote(raw),
            alt_indices=_collect_alt_indices(raw),
        )

        logger.debug(
            "[%s] 缓存入站消息 msg_idx=%s id=%s sender=%s content=%r "
            "attachments=%d",
            PLUGIN_NAME,
            msg_idx or "-",
            message_id,
            sender or "-",
            content[:80],
            len(attachments),
        )

    def _remember_recent(
        self,
        group_openid: str,
        message_id: str,
        msg_idx: str,
        sender: str,
        content: str,
        *,
        raw_content: str = "",
        attachments: list[dict[str, Any]] | None = None,
        message_type: Any = None,
        timestamp: str = "",
        inner_quote: str = "",
        alt_indices: list[str] | None = None,
    ) -> None:
        """记录最近入站消息，用于引用索引对不上时按内容/附件兜底。"""
        now = time.monotonic()
        records = self._recent_inbound.setdefault(group_openid, [])
        payload = {
            "msg_idx": msg_idx,
            "sender": sender,
            "content": content,
            "raw_content": raw_content,
            "inner_quote": inner_quote,
            "alt_indices": alt_indices or [],
            "attachments": attachments or [],
            "message_type": message_type,
            "timestamp": timestamp,
            "created_at": now,
            "expire_at": now + self._ttl(),
        }
        # 同一个 message_id 可能同时经过适配器钩子和事件监听器，去重。
        existed = False
        for record in reversed(records[-8:]):
            if str(record.get("message_id") or "") == message_id:
                record.update(payload)
                existed = True
                break
        if not existed:
            records.append({"message_id": message_id, **payload})
            self._prune_recent(records, now)
            if len(records) > 5000:
                del records[: len(records) - 5000]

        self._persist_message(
            group_openid,
            message_id,
            msg_idx,
            sender,
            content,
            raw_content,
            message_type,
            timestamp,
            attachments or [],
            inner_quote,
            alt_indices or [],
        )

    def _prune_recent(self, records: list[dict[str, Any]], now: float) -> None:
        expire_count = 0
        for record in records:
            if float(record.get("expire_at") or 0) <= now:
                expire_count += 1
            else:
                break
        if expire_count:
            del records[:expire_count]

    def _find_by_alt_index(self, group_openid: str, key: str) -> str:
        """用消息内嵌套的 msg_idx/id 等索引反查消息。"""
        if not key:
            return ""
        records = self._recent_inbound.get(group_openid) or []
        now = time.monotonic()
        ids: list[str] = []
        for record in records:
            if float(record.get("expire_at") or 0) <= now:
                continue
            if key in (record.get("alt_indices") or []):
                message_id = str(record.get("message_id") or "")
                if message_id:
                    ids.append(message_id)
        unique = list(dict.fromkeys(ids))
        if len(unique) == 1:
            logger.debug(
                "[%s] 引用索引未命中主缓存，通过嵌套索引匹配到 id=%s",
                PLUGIN_NAME,
                unique[0],
            )
            return unique[0]
        if len(unique) > 1:
            logger.warning(
                "[%s] 嵌套索引匹配到多条消息，为避免误删已跳过：%s",
                PLUGIN_NAME,
                unique[:5],
            )
        return ""

    def _find_recent_inbound(
        self,
        group_openid: str,
        sender: str,
        content: str,
        *,
        attachments: list[dict[str, Any]] | None = None,
        raw_content: str = "",
        inner_quote: str = "",
        forward_items: list[str] | None = None,
    ) -> str:
        """索引对不上时，按内容/原始文本/附件找唯一一条消息。

        ``sender`` 为空时不按发送人过滤，但仍然要求匹配结果唯一，避免误删。
        """
        records: list[dict[str, Any]] = []
        now = time.monotonic()
        for record in self._recent_inbound.get(group_openid) or []:
            if float(record.get("expire_at") or 0) <= now:
                continue
            if now - float(record.get("created_at") or 0) > self._ttl():
                continue
            if sender and str(record.get("sender") or "") != sender:
                continue
            records.append(record)
        if not records:
            return ""

        normalized = " ".join(content.split())
        normalized_raw = " ".join(raw_content.split())

        def collect(predicate) -> list[str]:
            ids: list[str] = []
            for record in records:
                if predicate(record):
                    message_id = str(record.get("message_id") or "")
                    if message_id:
                        ids.append(message_id)
            return list(dict.fromkeys(ids))

        def pick(ids: list[str], reason: str) -> str:
            if len(ids) == 1:
                logger.debug(
                    "[%s] 引用索引未命中，按%s匹配到 id=%s",
                    PLUGIN_NAME,
                    reason,
                    ids[0],
                )
                return ids[0]
            if len(ids) > 1:
                logger.warning(
                    "[%s] %s匹配到多条消息，为避免误删已跳过：%s",
                    PLUGIN_NAME,
                    reason,
                    ids[:5],
                )
            return ""

        # 0) 这条消息自己引用了什么。引用一条“引用回复消息”时最可靠。
        normalized_inner = " ".join(inner_quote.split())
        if normalized_inner:
            matched = pick(
                collect(
                    lambda record: " ".join(
                        str(record.get("inner_quote") or "").split()
                    )
                    == normalized_inner
                ),
                "关联引用",
            )
            if matched:
                return matched

        # 0.5) 合并转发/聊天记录消息本身。缓存里的 content 通常以
        #      “[群聊的聊天记录]” 开头，而引用记录的外层内容正好也是这个标记。
        if normalized.startswith("[群聊的聊天记录]"):
            prefix_matches: list[tuple[dict[str, Any], str]] = []
            for record in records:
                record_content = str(record.get("content") or "").lstrip()
                if not record_content.startswith("[群聊的聊天记录]"):
                    continue
                message_id = str(record.get("message_id") or "")
                if message_id:
                    prefix_matches.append((record, message_id))

            selected = prefix_matches
            if forward_items and prefix_matches:
                filtered = [
                    (record, message_id)
                    for record, message_id in prefix_matches
                    if all(
                        item
                        in " ".join(str(record.get("content") or "").split())
                        for item in forward_items
                    )
                ]
                if filtered:
                    selected = filtered

            forward_ids = list(
                dict.fromkeys(message_id for _, message_id in selected)
            )
            if (
                len(forward_ids) > 1
                and self.config.get("ambiguous_forward_policy", "skip")
                == "latest"
            ):
                _, latest_id = max(
                    selected,
                    key=lambda item: float(
                        item[0].get("created_at") or 0
                    ),
                )
                logger.warning(
                    "[%s] 合并转发匹配到多条，按 latest 策略选择最近一条：%s",
                    PLUGIN_NAME,
                    latest_id,
                )
                return latest_id

            matched = pick(forward_ids, "合并转发")
            if matched:
                return matched

        # 1) 原始 content 精确匹配。对 face/custom face 最有区分度。
        if normalized_raw:
            matched = pick(
                collect(
                    lambda record: (
                        " ".join(str(record.get("raw_content") or "").split())
                        == normalized_raw
                        or " ".join(str(record.get("content") or "").split())
                        == normalized_raw
                    )
                ),
                "原始文本",
            )
            if matched:
                return matched

        # 2) 普通文本精确匹配。`[图片]`、`[表情]` 这类占位符只有在
        #    已知发送人时才允许匹配，避免把别人的同类消息误当成目标。
        generic = normalized in {
            "",
            "[图片]",
            "[表情]",
            "[语音]",
            "[视频]",
            "[文件]",
            "[卡片]",
            "[转发消息]",
        }
        if normalized and (not generic or sender):
            matched = pick(
                collect(
                    lambda record: (
                        " ".join(str(record.get("content") or "").split())
                        == normalized
                        or " ".join(str(record.get("raw_content") or "").split())
                        == normalized
                    )
                ),
                "文本",
            )
            if matched:
                return matched

        # 3) 附件签名匹配。图片/语音/视频/文件引用时最可靠。
        if attachments:
            quote_signatures = _attachment_signatures(attachments)
            if quote_signatures:
                matched = pick(
                    collect(
                        lambda record: bool(
                            quote_signatures
                            & _attachment_signatures(
                                record.get("attachments") or []
                            )
                        )
                    ),
                    "附件",
                )
                if matched:
                    return matched

        return ""

    def _remember_abm(self, abm: Any) -> None:
        """从 AstrBot 适配器解析出的 AstrBotMessage 缓存入站消息。

        这个入口在 AstrBot 的唤醒/插件分发之前执行，因此普通群消息（没有 @
        机器人、没有唤醒前缀）也能被缓存，不依赖插件监听器是否被激活。
        """
        raw = getattr(getattr(abm, "raw_message", None), "raw_data", None)
        if not isinstance(raw, dict):
            return
        group_openid = str(
            raw.get("group_openid") or getattr(abm, "group_id", "") or ""
        ).strip()
        message_id = str(
            getattr(abm, "message_id", "") or raw.get("id") or ""
        ).strip()
        if not group_openid or not message_id:
            return

        msg_idx = _ext_map(raw).get("msg_idx", "")
        if msg_idx:
            self._cache_put(group_openid, msg_idx, message_id)

        author = _as_dict(raw.get("author"))
        sender = str(
            getattr(getattr(abm, "sender", None), "user_id", "")
            or author.get("member_openid")
            or author.get("id")
            or author.get("user_openid")
            or ""
        ).strip()
        content = str(
            getattr(abm, "message_str", "") or raw.get("content") or ""
        ).strip()
        raw_content = str(raw.get("content") or "")
        self._remember_recent(
            group_openid,
            message_id,
            msg_idx,
            sender,
            content,
            raw_content=raw_content,
            attachments=_compact_attachments(raw),
            message_type=raw.get("message_type"),
            timestamp=str(raw.get("timestamp") or ""),
            inner_quote=_extract_inner_quote(raw),
            alt_indices=_collect_alt_indices(raw),
        )

    @staticmethod
    def _extract_response_ids(ret: Any) -> tuple[str, str]:
        """从发送响应里取出 (ref_idx, message_id)。"""
        if ret is None:
            return "", ""

        ref_idx = ""
        message_id = ""
        if isinstance(ret, dict):
            ext_info = _as_dict(ret.get("ext_info"))
            ref_idx = str(
                ext_info.get("ref_idx")
                or ret.get("ref_idx")
                or ret.get("msg_idx")
                or ""
            ).strip()
            message_id = str(ret.get("id") or ret.get("message_id") or "").strip()
        else:
            message_id = str(getattr(ret, "id", "") or "").strip()
            ref_idx = str(getattr(ret, "ref_idx", "") or "").strip()
            ext_info = getattr(ret, "ext_info", None)
            if isinstance(ext_info, dict):
                ref_idx = str(ext_info.get("ref_idx") or ref_idx).strip()

        return ref_idx, message_id

    def _store_outgoing_ids(
        self,
        group_openid: str,
        ref_idx: str,
        message_id: str,
    ) -> None:
        if not message_id:
            return
        now = time.monotonic()
        expire_at = now + self._ttl()

        # 全局映射：不依赖是否能从发送 lambda 里拿到 group_openid。
        if ref_idx:
            self._sent_ids[ref_idx] = (message_id, expire_at)
        self._sent_ids[message_id] = (message_id, expire_at)
        if len(self._sent_ids) > 20000:
            self._prune_sent_ids(now)
            while len(self._sent_ids) > 20000:
                self._sent_ids.pop(next(iter(self._sent_ids)), None)

        # 按群映射：优先使用，避免不同群之间串数据。
        if group_openid and ref_idx:
            self._cache_put(group_openid, ref_idx, message_id)

        if ref_idx:
            self._persist_sent_ref(group_openid, ref_idx, message_id)

        logger.debug(
            "[%s] 缓存出站消息 group=%s ref=%s id=%s",
            PLUGIN_NAME,
            group_openid or "-",
            ref_idx or "-",
            message_id,
        )

    def _persist_sent_ref(
        self, group_openid: str, ref_idx: str, message_id: str
    ) -> None:
        if self._db is None or not ref_idx or not message_id:
            return
        try:
            self._db.execute(
                """
                INSERT OR REPLACE INTO sent_refs (
                    ref_idx, message_id, group_openid, created_at
                ) VALUES (?, ?, ?, ?)
                """,
                (ref_idx, message_id, group_openid, time.time()),
            )
            self._db.commit()
            self._db_writes += 1
            if self._db_writes % 200 == 0:
                self._cleanup_db()
        except Exception:
            logger.debug(
                "[%s] 写入出站引用缓存失败", PLUGIN_NAME, exc_info=True
            )

    def _prune_sent_ids(self, now: float) -> None:
        for key, (_, expire_at) in list(self._sent_ids.items()):
            if expire_at <= now:
                self._sent_ids.pop(key, None)

    def _sent_ids_get(self, key: str) -> str:
        item = self._sent_ids.get(key)
        if not item:
            return ""
        message_id, expire_at = item
        if expire_at <= time.monotonic():
            self._sent_ids.pop(key, None)
            return ""
        return message_id

    def _remember_outgoing(self, group_openid: str, ret: Any) -> None:
        """记录机器人自己发送的消息，供“引用机器人消息”场景使用。"""
        ref_idx, message_id = self._extract_response_ids(ret)
        self._store_outgoing_ids(group_openid, ref_idx, message_id)

    def _remember_send_response(self, send_func: Any, ret: Any) -> None:
        """从 ``_send_with_markdown_fallback`` 的返回值记录出站消息。"""
        ref_idx, message_id = self._extract_response_ids(ret)
        group_openid = _group_from_send_func(send_func)
        self._store_outgoing_ids(group_openid, ref_idx, message_id)

    # ------------------------------------------------------------------
    # 入站消息缓存钩子（不依赖插件监听器是否被唤醒）
    # ------------------------------------------------------------------

    def _install_qq_inbound_patch(self) -> None:
        """包装 QQ 官方适配器的消息解析入口，缓存所有入站群消息。"""
        try:
            from astrbot.core.platform.sources.qqofficial import (
                qqofficial_platform_adapter as qq_adapter_module,
            )

            adapter_cls = qq_adapter_module.QQOfficialPlatformAdapter
        except Exception:
            logger.debug(
                "[%s] 未找到 QQ 官方适配器，跳进入站缓存钩子", PLUGIN_NAME
            )
            return

        current = getattr(adapter_cls, "_parse_from_qqofficial", None)
        if not callable(current):
            return

        try:
            descriptor = inspect.getattr_static(
                adapter_cls, "_parse_from_qqofficial"
            )
        except AttributeError:
            descriptor = None
        is_static = isinstance(descriptor, staticmethod)

        if getattr(current, _QQ_IN_PLUGIN_ATTR, None) is not None:
            setattr(current, _QQ_IN_PLUGIN_ATTR, self)
            self._qq_inbound_patch = (adapter_cls, current, is_static)
            return

        original = current

        async def wrapper(*args: Any, **kwargs: Any) -> Any:
            abm = await original(*args, **kwargs)
            try:
                active = getattr(wrapper, _QQ_IN_PLUGIN_ATTR, None)
                if active is not None:
                    active._remember_abm(abm)
            except Exception:
                logger.debug(
                    "[%s] 缓存 QQ 官方入站消息失败", PLUGIN_NAME, exc_info=True
                )
            return abm

        setattr(wrapper, _QQ_IN_PLUGIN_ATTR, self)
        setattr(wrapper, _QQ_IN_ORIGINAL_ATTR, original)
        if is_static:
            adapter_cls._parse_from_qqofficial = staticmethod(wrapper)
        else:
            adapter_cls._parse_from_qqofficial = wrapper
        self._qq_inbound_patch = (adapter_cls, wrapper, is_static)
        logger.info("[%s] 已挂载 QQ 官方入站消息缓存钩子", PLUGIN_NAME)

    def _uninstall_qq_inbound_patch(self) -> None:
        patch = self._qq_inbound_patch
        if patch is None:
            return
        adapter_cls, wrapper, is_static = patch
        try:
            current = getattr(adapter_cls, "_parse_from_qqofficial", None)
            if (
                current is wrapper
                and getattr(wrapper, _QQ_IN_PLUGIN_ATTR, None) is self
            ):
                original = getattr(wrapper, _QQ_IN_ORIGINAL_ATTR, None)
                if original is not None:
                    if is_static:
                        adapter_cls._parse_from_qqofficial = staticmethod(original)
                    else:
                        adapter_cls._parse_from_qqofficial = original
        except Exception:
            logger.debug(
                "[%s] 恢复 QQ 官方入站解析入口失败", PLUGIN_NAME, exc_info=True
            )
        self._qq_inbound_patch = None

    # ------------------------------------------------------------------
    # 机器人发送响应缓存（覆盖“引用的消息是机器人自己发的”）
    # ------------------------------------------------------------------

    def _install_qq_event_patch(self) -> None:
        """包装 AstrBot QQ 官方发送入口，捕获所有出站消息的 id/ref_idx。

        只包装 ``post_group_message`` 不够稳：不同 AstrBot 版本、主动发送和
        Webhook 路径可能拿到不同的 ``api`` 实例。``_send_with_markdown_fallback``
        是 QQ 官方事件类上的静态方法，所有群聊发送都会经过它，因此作为主入口。
        """
        try:
            from astrbot.core.platform.sources.qqofficial import (
                qqofficial_message_event as qq_event_module,
            )

            QQOfficialMessageEvent = qq_event_module.QQOfficialMessageEvent
        except Exception:
            logger.debug(
                "[%s] 未找到 QQ 官方事件类，跳过高阶发送钩子", PLUGIN_NAME
            )
            return

        current = getattr(
            QQOfficialMessageEvent, "_send_with_markdown_fallback", None
        )
        if not callable(current):
            return

        # 兼容不同 AstrBot 版本：可能是 staticmethod，也可能是实例方法。
        try:
            descriptor = inspect.getattr_static(
                QQOfficialMessageEvent, "_send_with_markdown_fallback"
            )
        except AttributeError:
            descriptor = None
        is_static = isinstance(descriptor, staticmethod)

        # 已经由本插件（可能是热重载前的旧实例）包装过：只切换活动实例。
        if getattr(current, _QQ_SEND_PLUGIN_ATTR, None) is not None:
            setattr(current, _QQ_SEND_PLUGIN_ATTR, self)
            self._qq_event_patch = (QQOfficialMessageEvent, current, is_static)
            return

        original = current

        async def wrapper(*args: Any, **kwargs: Any) -> Any:
            ret = await original(*args, **kwargs)
            try:
                active = getattr(wrapper, _QQ_SEND_PLUGIN_ATTR, None)
                if active is not None:
                    send_func = kwargs.get("send_func")
                    if not callable(send_func):
                        send_func = next(
                            (arg for arg in args if callable(arg)), None
                        )
                    active._remember_send_response(send_func, ret)
            except Exception:
                logger.debug(
                    "[%s] 记录 QQ 官方出站消息失败", PLUGIN_NAME, exc_info=True
                )
            return ret

        setattr(wrapper, _QQ_SEND_PLUGIN_ATTR, self)
        setattr(wrapper, _QQ_SEND_ORIGINAL_ATTR, original)
        if is_static:
            QQOfficialMessageEvent._send_with_markdown_fallback = staticmethod(
                wrapper
            )
        else:
            QQOfficialMessageEvent._send_with_markdown_fallback = wrapper
        self._qq_event_patch = (QQOfficialMessageEvent, wrapper, is_static)
        logger.info("[%s] 已挂载 QQ 官方出站消息缓存钩子", PLUGIN_NAME)

    def _uninstall_qq_event_patch(self) -> None:
        patch = self._qq_event_patch
        if patch is None:
            return
        event_cls, wrapper, is_static = patch
        try:
            current = getattr(event_cls, "_send_with_markdown_fallback", None)
            if (
                current is wrapper
                and getattr(wrapper, _QQ_SEND_PLUGIN_ATTR, None) is self
            ):
                original = getattr(wrapper, _QQ_SEND_ORIGINAL_ATTR, None)
                if original is not None:
                    if is_static:
                        event_cls._send_with_markdown_fallback = staticmethod(
                            original
                        )
                    else:
                        event_cls._send_with_markdown_fallback = original
        except Exception:
            logger.debug(
                "[%s] 恢复 QQ 官方发送入口失败", PLUGIN_NAME, exc_info=True
            )
        self._qq_event_patch = None

    def _patch_platform_clients(self) -> None:
        try:
            platforms = self.context.platform_manager.get_insts()
        except Exception:
            logger.debug("[%s] 获取平台实例失败", PLUGIN_NAME, exc_info=True)
            return

        seen: set[int] = set()
        for platform in platforms:
            try:
                if platform.meta().name not in QQ_PLATFORM_NAMES:
                    continue
                client = platform.get_client()
            except Exception:
                logger.debug(
                    "[%s] 读取 QQ 官方平台客户端失败", PLUGIN_NAME, exc_info=True
                )
                continue
            if id(client) in seen:
                continue
            seen.add(id(client))
            self._patch_client(client)

    def _patch_client(self, client: Any) -> None:
        api = getattr(client, "api", None)
        if api is None or not hasattr(api, "post_group_message"):
            return
        if any(api is patched for patched in self._patched_apis):
            return

        # 保存真正的原始方法。热重载后再次包装时，始终调用原始方法，避免套娃。
        original = getattr(api, _PATCH_ATTR, None)
        if original is None:
            original = api.post_group_message
            setattr(api, _PATCH_ATTR, original)

        async def wrapper(*args: Any, **kwargs: Any) -> Any:
            ret = await original(*args, **kwargs)
            try:
                group_openid = kwargs.get("group_openid")
                if group_openid is None and args:
                    group_openid = args[0]
                self._remember_outgoing(str(group_openid or ""), ret)
            except Exception:
                logger.debug(
                    "[%s] 记录机器人发送消息失败", PLUGIN_NAME, exc_info=True
                )
            return ret

        api.post_group_message = wrapper
        self._patched_apis.append(api)

    def _unpatch_platform_clients(self) -> None:
        for api in self._patched_apis:
            try:
                if getattr(api, _PATCH_ATTR, None) is None:
                    continue
                # 删除实例属性，恢复类上的原始方法。
                try:
                    delattr(api, "post_group_message")
                except AttributeError:
                    pass
                try:
                    delattr(api, _PATCH_ATTR)
                except AttributeError:
                    pass
            except Exception:
                logger.debug(
                    "[%s] 恢复 QQ 官方发送方法失败", PLUGIN_NAME, exc_info=True
                )
        self._patched_apis.clear()

    @filter.on_platform_loaded()
    async def _on_platform_loaded(self) -> None:
        """插件加载后才添加的平台也能被包装。"""
        self._install_qq_inbound_patch()
        self._install_qq_event_patch()
        self._patch_platform_clients()

    # ------------------------------------------------------------------
    # 事件处理
    # ------------------------------------------------------------------

    @filter.event_message_type(
        filter.EventMessageType.GROUP_MESSAGE, priority=100
    )
    @filter.platform_adapter_type(
        filter.PlatformAdapterType.QQOFFICIAL
        | filter.PlatformAdapterType.QQOFFICIAL_WEBHOOK
    )
    async def _cache_group_message(self, event: AstrMessageEvent) -> None:
        """缓存所有能收到的群消息。需要在 /撤回 指令之前执行。"""
        try:
            raw = _raw_payload(event)
            if not raw.get("group_openid"):
                return
            self._remember_inbound(event)
        except Exception:
            logger.debug("[%s] 缓存群消息失败", PLUGIN_NAME, exc_info=True)

    @filter.command("撤回", alias={"recall"})
    @filter.platform_adapter_type(
        filter.PlatformAdapterType.QQOFFICIAL
        | filter.PlatformAdapterType.QQOFFICIAL_WEBHOOK
    )
    async def recall_quoted_message(self, event: AstrMessageEvent) -> None:
        """引用一条消息后发送 /撤回，撤回被引用的那条消息。"""
        group_openid = ""
        target_id = ""
        try:
            raw = _raw_payload(event)
            group_openid = str(
                raw.get("group_openid") or event.get_group_id() or ""
            ).strip()
            if not group_openid:
                logger.warning(
                    "[%s] 撤回失败：当前会话不是 QQ 群聊", PLUGIN_NAME
                )
                await self._reply(event, "仅支持在 QQ 群聊中使用 /撤回。")
                return

            if not self._is_allowed(event, raw):
                logger.warning(
                    "[%s] 撤回失败：发送者没有权限 | group=%s sender=%s",
                    PLUGIN_NAME,
                    group_openid,
                    self._safe_sender(event),
                )
                await self._reply(event, "只有群主/管理员可以使用 /撤回。")
                return

            target_id = self._resolve_quoted_message_id(
                event, raw, group_openid
            )
            command_message_id = str(
                getattr(event.message_obj, "message_id", "") or ""
            ).strip()
            if target_id and command_message_id and target_id == command_message_id:
                logger.error(
                    "[%s] 拒绝撤回：解析到的目标是当前 /撤回 指令消息本身 | "
                    "group=%s sender=%s message_id=%s",
                    PLUGIN_NAME,
                    group_openid,
                    self._safe_sender(event),
                    command_message_id,
                )
                await self._reply(
                    event,
                    "撤回失败：解析到的目标是 /撤回 指令消息本身，已取消。"
                    "请重新引用要撤回的消息再试。",
                )
                return
            if not target_id:
                from_bot = _quoted_author_is_bot(raw)
                is_chat_record = _looks_like_chat_record(raw)
                if is_chat_record:
                    logger.warning(
                        "[%s] 撤回失败：引用的是聊天记录/合并转发 | "
                        "group=%s sender=%s 说明=QQ 对聊天记录只提供 TMP_ 索引或"
                        "记录文本，不提供其中单条消息的 d.id，无法调用撤回接口。"
                        "请引用一条普通的单条消息再试",
                        PLUGIN_NAME,
                        group_openid,
                        self._safe_sender(event),
                    )
                else:
                    logger.warning(
                        "[%s] 撤回失败：没有找到被引用消息的 ID | "
                        "group=%s sender=%s 引用消息来自机器人=%s cache_ttl=%ss "
                        "说明=引用索引未命中缓存，且“同群+同发送人+同文本/"
                        "原始文本/附件/关联引用”兜底也没有找到唯一匹配。常见原因："
                        "原消息在插件启用前发送、机器人没有收到原消息、"
                        "缓存已过期，或存在多条相同内容无法唯一定位",
                        PLUGIN_NAME,
                        group_openid,
                        self._safe_sender(event),
                        from_bot,
                        self._ttl(),
                    )
                if is_chat_record:
                    text = (
                        "引用的是聊天记录/合并转发，QQ 没有提供其中单条消息的 ID，"
                        "无法直接撤回。请引用一条普通的单条消息再试。"
                    )
                elif from_bot:
                    text = (
                        "没有找到这条机器人消息的 ID。插件只缓存启用/重载之后"
                        "机器人发送的消息；请让机器人重新发一条，再引用新消息测试。"
                    )
                else:
                    text = (
                        "没有找到被引用消息的 ID。请引用一条消息后再发送 /撤回；"
                        "如果仍然失败，请确认机器人已开启“接收所有消息”，"
                        "且目标消息未超过缓存时间。"
                    )
                await self._reply(event, text)
                return

            bot = getattr(event, "bot", None)
            if bot is None:
                platform = self.context.get_platform_inst(
                    event.get_platform_id()
                )
                bot = platform.get_client()

            await self._delete_group_message(bot, group_openid, target_id)
            logger.info(
                "[%s] 撤回成功 | group=%s message_id=%s sender=%s",
                PLUGIN_NAME,
                group_openid,
                target_id,
                self._safe_sender(event),
            )
            await self._reply(event, "已撤回引用消息。")
        except QQApiError as exc:
            logger.warning(
                "[%s] 撤回失败 | group=%s message_id=%s status=%s "
                "code=%s reason=%s qq_message=%s body=%s",
                PLUGIN_NAME,
                group_openid or "-",
                target_id or "-",
                exc.status,
                exc.code if exc.code is not None else "-",
                exc.reason,
                exc.raw_message or "-",
                (exc.body or "")[:500],
            )
            if exc.code is not None:
                await self._reply(
                    event, f"撤回失败：{exc.reason}（错误码 {exc.code}）"
                )
            else:
                await self._reply(event, f"撤回失败：{exc.reason}")
        except Exception as exc:
            logger.exception(
                "[%s] 撤回异常 | group=%s message_id=%s",
                PLUGIN_NAME,
                group_openid or "-",
                target_id or "-",
            )
            await self._reply(event, f"撤回失败：{exc}")
        finally:
            # 不要让 /撤回 继续进入 LLM 或其他插件。
            event.stop_event()

    @staticmethod
    def _safe_sender(event: AstrMessageEvent) -> str:
        try:
            return str(event.get_sender_id() or "")
        except Exception:
            return ""

    # ------------------------------------------------------------------
    # 解析与权限
    # ------------------------------------------------------------------

    def _is_allowed(
        self, event: AstrMessageEvent, raw: dict[str, Any]
    ) -> bool:
        if not self.config.get("only_group_admin", False):
            return True

        sender_id = str(
            getattr(event, "get_sender_id", lambda: "")() or ""
        ).strip()
        allowed_users = {
            str(item).strip()
            for item in (self.config.get("allowed_users") or [])
            if str(item).strip()
        }
        if sender_id and sender_id in allowed_users:
            return True

        # AstrBot WebUI 中配置的管理员。
        if getattr(event, "role", "") == "admin":
            return True

        author = _as_dict(raw.get("author"))
        role = str(author.get("member_role") or "").strip()
        if not role:
            raw_message = getattr(event.message_obj, "raw_message", None)
            role = str(
                getattr(getattr(raw_message, "author", None), "member_role", "")
                or ""
            ).strip()
        return role in {"owner", "admin"}

    def _resolve_quoted_message_id(
        self,
        event: AstrMessageEvent,
        raw: dict[str, Any],
        group_openid: str,
    ) -> str:
        """从引用事件中解析出可用于 DELETE 的消息 ID。"""
        candidates: list[str] = []

        for component in event.get_messages():
            if isinstance(component, Reply):
                reply_id = str(getattr(component, "id", "") or "").strip()
                if reply_id:
                    candidates.append(reply_id)

        reference = _as_dict(raw.get("message_reference"))
        reference_id = str(reference.get("message_id") or "").strip()
        if reference_id:
            candidates.append(reference_id)

        elements = raw.get("msg_elements")
        if isinstance(elements, list) and elements:
            first = _as_dict(elements[0])
            for key in ("id", "message_id", "msg_idx"):
                value = str(first.get(key) or "").strip()
                if value:
                    candidates.append(value)

        ref_idx = _ext_map(raw).get("ref_msg_idx", "")
        if ref_idx:
            candidates.append(ref_idx)

        # 去重且保持顺序
        ordered = list(dict.fromkeys(candidates))

        # 引用索引先查缓存，命中的就是原消息的 d.id。
        for candidate in ordered:
            cached = self._cache_get(group_openid, candidate)
            if cached:
                return cached
            cached = self._sent_ids_get(candidate)
            if cached:
                return cached

        # 合并转发/聊天记录等消息可能把索引放在嵌套 msg_elements 里。
        for candidate in ordered:
            found = self._find_by_alt_index(group_openid, candidate)
            if found:
                return found

        # 有些适配器/场景会直接给出 ROBOT1.0_... 形式的真实消息 ID。
        for candidate in ordered:
            if not candidate.upper().startswith(_INDEX_PREFIXES):
                return candidate

        # 索引格式对不上时，用“同群 + 同发送人 + 同文本”做最后兜底。
        # 例如引用索引是新的长 REFIDX，而原始消息事件里的 msg_idx 是旧格式。
        if isinstance(elements, list) and elements:
            quoted = _as_dict(elements[0])
            quoted_content = str(quoted.get("content") or "").strip()
            quoted_attachments = _compact_attachments(quoted)
            quoted_author = _as_dict(quoted.get("author"))
            quoted_sender = str(
                quoted_author.get("member_openid")
                or quoted_author.get("id")
                or quoted_author.get("user_openid")
                or ""
            ).strip()
            if quoted_content or quoted_attachments:
                matched_id = self._find_recent_inbound(
                    group_openid,
                    quoted_sender,
                    quoted_content,
                    attachments=quoted_attachments,
                    raw_content=str(quoted.get("content") or ""),
                )
                if matched_id:
                    return matched_id

                # 单条消息的“引用回复”也可能被 QQ 包装成
                # `=== 消息 1 ===` 记录格式；解析出外层内容和关联引用再试。
                outer, inner, is_multi = _parse_record_quote(quoted_content)
                if not is_multi and (outer or inner):
                    record_attachments: list[dict[str, Any]] = []
                    if not outer or outer in {
                        "[图片]",
                        "[表情]",
                        "[语音]",
                        "[视频]",
                        "[文件]",
                    }:
                        record_attachments = quoted_attachments
                    forward_items = (
                        _parse_record_items(quoted_content)
                        if outer.startswith("[群聊的聊天记录]")
                        else None
                    )
                    matched_id = self._find_recent_inbound(
                        group_openid,
                        quoted_sender,
                        outer,
                        attachments=record_attachments,
                        raw_content=outer,
                        inner_quote=inner,
                        forward_items=forward_items,
                    )
                    if matched_id:
                        return matched_id

        recent = self._recent_inbound.get(group_openid) or []
        recent_summary = [
            {
                "sender": str(record.get("sender") or "")[:10],
                "content": str(record.get("content") or "")[:30],
                "inner_quote": str(record.get("inner_quote") or "")[:30],
                "msg_idx": str(record.get("msg_idx") or "")[:30],
                "alt_indices": [
                    str(item)[:30]
                    for item in (record.get("alt_indices") or [])[:3]
                ],
                "id": str(record.get("message_id") or "")[:18],
            }
            for record in recent[-5:]
        ]
        quoted_debug: dict[str, Any] | None = None
        if isinstance(elements, list) and elements:
            first = _as_dict(elements[0])
            quoted_debug = {
                "content": str(first.get("content") or "")[:80],
                "attachments": _compact_attachments(first),
                "author": _as_dict(first.get("author")),
            }
        logger.warning(
            "[%s] 没有找到被引用消息的 ID：引用索引未命中缓存，"
            "内容/附件兜底也未找到唯一匹配 | group=%s candidates=%s "
            "group_cache=%d sent_cache=%d cache_ttl=%ss quoted=%s recent=%s",
            PLUGIN_NAME,
            group_openid,
            ordered or "-",
            len(self._cache),
            len(self._sent_ids),
            self._ttl(),
            quoted_debug or "-",
            recent_summary,
        )
        return ""

    # ------------------------------------------------------------------
    # QQ OpenAPI
    # ------------------------------------------------------------------

    async def _delete_group_message(
        self, bot: Any, group_openid: str, message_id: str
    ) -> str:
        http = getattr(getattr(bot, "api", None), "_http", None)
        if http is None:
            raise RuntimeError("无法获取 QQ 机器人 HTTP 客户端")

        await http.check_session()
        path = (
            f"/v2/groups/{quote(group_openid, safe='')}"
            f"/messages/{quote(message_id, safe='')}"
        )

        last_error: Exception | None = None
        # 先使用 AstrBot 当前 botpy 的域名，再回退到 2026-08 起的新域名。
        for route_cls in (Route, QQBotRoute):
            route = route_cls("DELETE", path)
            route.is_sandbox = bool(getattr(http, "is_sandbox", False))
            try:
                async with http._session.request(
                    method=route.method,
                    url=route.url,
                    headers=http._headers,
                    timeout=ClientTimeout(
                        total=float(getattr(http, "timeout", 20) or 20)
                    ),
                ) as response:
                    body = await response.text()
                    if 200 <= response.status < 300:
                        # 少数情况下 QQ 会用 2xx 返回错误码，也要按失败处理。
                        try:
                            data = json.loads(body) if body.strip() else None
                        except (TypeError, ValueError):
                            data = None
                        if isinstance(data, dict):
                            raw_code = (
                                data.get("code")
                                or data.get("err_code")
                                or data.get("error_code")
                            )
                            try:
                                code = (
                                    int(raw_code)
                                    if raw_code is not None
                                    else 0
                                )
                            except (TypeError, ValueError):
                                code = 0
                            if code:
                                raise QQApiError(response.status, body)
                        return body
                    raise QQApiError(response.status, body)
            except QQApiError as exc:
                # 404/5xx 可能是旧域名已下线，换新域名再试一次。
                if exc.status == 404 or 500 <= exc.status < 600:
                    last_error = exc
                    continue
                raise
            except (aiohttp.ClientError, asyncio.TimeoutError, OSError) as exc:
                last_error = exc
                continue

        if last_error is not None:
            raise last_error
        raise RuntimeError("撤回请求未执行")

    async def _reply(self, event: AstrMessageEvent, text: str) -> None:
        if not self.config.get("reply_enabled", True):
            return
        try:
            await event.send(event.plain_result(text))
        except Exception:
            logger.exception("[%s] 发送回复失败", PLUGIN_NAME)
