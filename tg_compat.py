"""Bot API webhook update adapter, Markdown-to-entities converter, and <50MB fallback sender."""

from __future__ import annotations

import inspect
import json
import os
import re
from types import SimpleNamespace
from typing import Any, Optional

import httpx
from pyrogram.errors import FloodWait, MessageNotModified

BOT_API_MAX_DOWNLOAD_BYTES = 20 * 1024 * 1024
from pyrogram.parser.markdown import Markdown
from pyrogram.raw import types as raw_types
from pyrogram.types import InlineKeyboardButton, InlineKeyboardMarkup

_MD_PARSER = Markdown(None)

_ENTITY_TYPE_MAP = {
    raw_types.MessageEntityBold: "bold",
    raw_types.MessageEntityItalic: "italic",
    raw_types.MessageEntityUnderline: "underline",
    raw_types.MessageEntityStrike: "strikethrough",
    raw_types.MessageEntitySpoiler: "spoiler",
    raw_types.MessageEntityCode: "code",
    raw_types.MessageEntityPre: "pre",
    raw_types.MessageEntityTextUrl: "text_link",
}


async def async_markdown_to_bot_api(text: str) -> tuple[str, list[dict[str, Any]]]:
    """Parse Pyrogram Markdown (**bold**, `code`, [label](url)) into Bot API text + entities JSON."""
    parsed = await _MD_PARSER.parse(text or "")
    plain = str(parsed.get("message") or "")
    entities_out: list[dict[str, Any]] = []
    for ent in parsed.get("entities") or []:
        ent_type = _ENTITY_TYPE_MAP.get(type(ent))
        if not ent_type:
            continue
        item: dict[str, Any] = {
            "type": ent_type,
            "offset": int(ent.offset),
            "length": int(ent.length),
        }
        if ent_type == "text_link":
            item["url"] = str(ent.url)
        elif ent_type == "pre" and getattr(ent, "language", None):
            item["language"] = str(ent.language)
        entities_out.append(item)
    return plain, entities_out


def markup_to_bot_api_dict(reply_markup: Optional[InlineKeyboardMarkup]) -> Optional[dict[str, Any]]:
    """Serialize Pyrogram InlineKeyboardMarkup to a Bot API reply_markup JSON dict."""
    if not reply_markup or not getattr(reply_markup, "inline_keyboard", None):
        return None
    rows = []
    for row in reply_markup.inline_keyboard:
        row_items = []
        for btn in row:
            btn_obj: dict[str, Any] = {"text": btn.text}
            if getattr(btn, "callback_data", None):
                btn_obj["callback_data"] = btn.callback_data
            if getattr(btn, "url", None):
                btn_obj["url"] = btn.url
            row_items.append(btn_obj)
        if row_items:
            rows.append(row_items)
    return {"inline_keyboard": rows}


def dict_to_pyrogram_markup(data: Optional[dict[str, Any]]) -> Optional[InlineKeyboardMarkup]:
    """Deserialize a Bot API reply_markup dict into a Pyrogram InlineKeyboardMarkup."""
    if not data or not isinstance(data, dict):
        return None
    raw_rows = data.get("inline_keyboard") or []
    rows = []
    for row in raw_rows:
        btns = []
        for btn in row:
            if not isinstance(btn, dict):
                continue
            btns.append(
                InlineKeyboardButton(
                    text=str(btn.get("text") or ""),
                    callback_data=btn.get("callback_data"),
                    url=btn.get("url"),
                )
            )
        if btns:
            rows.append(btns)
    return InlineKeyboardMarkup(rows) if rows else None


async def bot_api_call(
    http_cli: httpx.AsyncClient,
    bot_token: str,
    method: str,
    payload: dict[str, Any],
) -> dict[str, Any]:
    """Execute a Telegram Bot API JSON POST request with FloodWait & MessageNotModified translation."""
    url = f"https://api.telegram.org/bot{bot_token}/{method}"
    resp = await http_cli.post(url, json=payload)
    data = resp.json()
    if data.get("ok"):
        return data

    err_code = int(data.get("error_code") or resp.status_code)
    desc = str(data.get("description") or "Telegram Bot API error")
    lower = desc.lower()

    if err_code == 429 or "too many requests" in lower:
        retry_after = int((data.get("parameters") or {}).get("retry_after") or 5)
        match = re.search(r"retry after (\d+)", lower)
        if match:
            retry_after = int(match.group(1))
        raise FloodWait(retry_after)
    if "message is not modified" in lower:
        raise MessageNotModified()
    raise RuntimeError(f"Telegram Bot API {method} ({err_code}): {desc}")


async def build_bot_api_text_payload(
    chat_id: int,
    text: str,
    disable_web_page_preview: Optional[bool] = None,
    reply_markup: Optional[InlineKeyboardMarkup] = None,
    parse_mode: Any = None,
    message_id: Optional[int] = None,
) -> dict[str, Any]:
    """Build Bot API sendMessage / editMessageText JSON payload supporting both HTML and Pyrogram Markdown."""
    payload: dict[str, Any] = {"chat_id": chat_id}
    if message_id is not None:
        payload["message_id"] = message_id

    if parse_mode is not None and "HTML" in str(parse_mode).upper():
        payload["text"] = text
        payload["parse_mode"] = "HTML"
    else:
        plain, entities = await async_markdown_to_bot_api(text)
        payload["text"] = plain
        if entities:
            payload["entities"] = entities

    if disable_web_page_preview:
        payload["link_preview_options"] = {"is_disabled": True}
        payload["disable_web_page_preview"] = True

    markup_dict = markup_to_bot_api_dict(reply_markup)
    if markup_dict is not None:
        payload["reply_markup"] = markup_dict

    return payload


def _doc_namespace(raw_doc: Any) -> Optional[SimpleNamespace]:
    if not isinstance(raw_doc, dict) or not raw_doc.get("file_id"):
        return None
    return SimpleNamespace(
        file_id=str(raw_doc["file_id"]),
        file_unique_id=str(raw_doc.get("file_unique_id") or ""),
        file_name=raw_doc.get("file_name"),
        mime_type=raw_doc.get("mime_type"),
        file_size=int(raw_doc.get("file_size") or 0),
    )


class BotApiMessage:
    """Drop-in async subset of pyrogram.types.Message backed by Telegram Bot API JSON calls."""

    def __init__(
        self,
        bot_token: str,
        http_cli: httpx.AsyncClient,
        chat_id: int,
        message_id: int,
        text: str = "",
        from_user_id: Optional[int] = None,
        from_username: Optional[str] = None,
        chat_username: Optional[str] = None,
        reply_markup: Optional[InlineKeyboardMarkup] = None,
        reply_to_message_id: Optional[int] = None,
        document: Optional[SimpleNamespace] = None,
    ) -> None:
        self._bot_token = bot_token
        self._http_cli = http_cli
        self.chat = SimpleNamespace(id=int(chat_id), username=chat_username)
        self.from_user = (
            SimpleNamespace(id=int(from_user_id), username=from_username)
            if from_user_id is not None
            else None
        )
        self.id = int(message_id)
        self.message_id = int(message_id)
        self.text = text
        self.reply_markup = reply_markup
        self._reply_to_message_id = reply_to_message_id
        self.document = document

    @classmethod
    def from_raw(
        cls,
        raw_msg: dict[str, Any],
        bot_token: str,
        http_cli: httpx.AsyncClient,
    ) -> "BotApiMessage":
        chat = raw_msg.get("chat") or {}
        from_user = raw_msg.get("from") or {}
        return cls(
            bot_token=bot_token,
            http_cli=http_cli,
            chat_id=int(chat["id"]),
            message_id=int(raw_msg.get("message_id") or 0),
            text=str(raw_msg.get("text") or raw_msg.get("caption") or ""),
            from_user_id=from_user.get("id"),
            from_username=from_user.get("username"),
            chat_username=chat.get("username"),
            reply_markup=dict_to_pyrogram_markup(raw_msg.get("reply_markup")),
            document=_doc_namespace(raw_msg.get("document")),
        )

    async def download(self, file_name: str, progress: Any = None) -> str:
        """Download a Bot API document (<=20MB, such as cookie.txt) to file_name."""
        doc = self.document
        if not doc or not getattr(doc, "file_id", None):
            raise RuntimeError("No downloadable document metadata in message.")
        if int(getattr(doc, "file_size", 0) or 0) > BOT_API_MAX_DOWNLOAD_BYTES:
            raise RuntimeError("Document exceeds Telegram Bot API 20 MB getFile limit.")
        info = await bot_api_call(self._http_cli, self._bot_token, "getFile", {"file_id": doc.file_id})
        file_path = str((info.get("result") or {}).get("file_path") or "").strip()
        if not file_path:
            raise RuntimeError("Telegram Bot API getFile did not return a file_path.")
        file_url = f"https://api.telegram.org/file/bot{self._bot_token}/{file_path.lstrip('/')}"
        os.makedirs(os.path.dirname(os.path.abspath(file_name)), exist_ok=True)
        total = int(getattr(doc, "file_size", 0) or (info.get("result") or {}).get("file_size") or 0)
        downloaded = 0
        async with self._http_cli.stream("GET", file_url, timeout=60.0) as resp:
            resp.raise_for_status()
            if total <= 0:
                total = int(resp.headers.get("content-length") or 0)
            with open(file_name, "wb") as out_fh:
                async for chunk in resp.aiter_bytes(chunk_size=65536):
                    if not chunk:
                        continue
                    out_fh.write(chunk)
                    downloaded += len(chunk)
                    if progress is not None:
                        res = progress(downloaded, total)
                        if inspect.isawaitable(res):
                            await res
        return file_name

    async def reply_text(
        self,
        text: str,
        parse_mode: Any = None,
        disable_web_page_preview: Optional[bool] = None,
        reply_markup: Optional[InlineKeyboardMarkup] = None,
        quote: bool = True,
    ) -> "BotApiMessage":
        payload = await build_bot_api_text_payload(
            chat_id=self.chat.id,
            text=text,
            disable_web_page_preview=disable_web_page_preview,
            reply_markup=reply_markup,
            parse_mode=parse_mode,
        )
        if quote and self.message_id:
            payload["reply_parameters"] = {"message_id": self.message_id, "allow_sending_without_reply": True}
        data = await bot_api_call(self._http_cli, self._bot_token, "sendMessage", payload)
        return BotApiMessage.from_raw(data["result"], self._bot_token, self._http_cli)

    async def edit_text(
        self,
        text: str,
        parse_mode: Any = None,
        disable_web_page_preview: Optional[bool] = None,
        reply_markup: Optional[InlineKeyboardMarkup] = None,
    ) -> "BotApiMessage":
        payload = await build_bot_api_text_payload(
            chat_id=self.chat.id,
            message_id=self.message_id,
            text=text,
            disable_web_page_preview=disable_web_page_preview,
            reply_markup=reply_markup,
            parse_mode=parse_mode,
        )
        data = await bot_api_call(self._http_cli, self._bot_token, "editMessageText", payload)
        result = data.get("result")
        if isinstance(result, dict):
            return BotApiMessage.from_raw(result, self._bot_token, self._http_cli)
        self.text = text
        self.reply_markup = reply_markup
        return self

    async def edit_reply_markup(self, reply_markup: Optional[InlineKeyboardMarkup] = None) -> None:
        payload: dict[str, Any] = {"chat_id": self.chat.id, "message_id": self.message_id}
        markup_dict = markup_to_bot_api_dict(reply_markup)
        if markup_dict is not None:
            payload["reply_markup"] = markup_dict
        await bot_api_call(self._http_cli, self._bot_token, "editMessageReplyMarkup", payload)
        self.reply_markup = reply_markup

    async def delete(self) -> None:
        await bot_api_call(
            self._http_cli,
            self._bot_token,
            "deleteMessage",
            {"chat_id": self.chat.id, "message_id": self.message_id},
        )


class BotApiCallbackQuery:
    """Drop-in async subset of pyrogram.types.CallbackQuery backed by Telegram Bot API JSON calls."""

    def __init__(
        self,
        bot_token: str,
        http_cli: httpx.AsyncClient,
        callback_id: str,
        data: str,
        message: BotApiMessage,
        from_user_id: Optional[int] = None,
        from_username: Optional[str] = None,
    ) -> None:
        self._bot_token = bot_token
        self._http_cli = http_cli
        self.id = str(callback_id)
        self.data = str(data)
        self.message = message
        self.from_user = (
            SimpleNamespace(id=int(from_user_id), username=from_username)
            if from_user_id is not None
            else None
        )

    @classmethod
    def from_raw(
        cls,
        raw_cb: dict[str, Any],
        bot_token: str,
        http_cli: httpx.AsyncClient,
    ) -> Optional["BotApiCallbackQuery"]:
        raw_msg = raw_cb.get("message")
        if not isinstance(raw_msg, dict) or not (raw_msg.get("chat") or {}).get("id"):
            return None
        from_user = raw_cb.get("from") or {}
        msg = BotApiMessage.from_raw(raw_msg, bot_token, http_cli)
        return cls(
            bot_token=bot_token,
            http_cli=http_cli,
            callback_id=str(raw_cb.get("id") or ""),
            data=str(raw_cb.get("data") or ""),
            message=msg,
            from_user_id=from_user.get("id"),
            from_username=from_user.get("username"),
        )

    async def answer(self, text: str = "", show_alert: bool = False) -> None:
        payload: dict[str, Any] = {"callback_query_id": self.id}
        if text:
            payload["text"] = text[:200]
        if show_alert:
            payload["show_alert"] = True
        try:
            await bot_api_call(self._http_cli, self._bot_token, "answerCallbackQuery", payload)
        except Exception:
            pass


def parse_webhook_update(
    update: dict[str, Any],
    bot_token: str,
    http_cli: httpx.AsyncClient,
) -> tuple[Optional[str], Any]:
    """Convert a Telegram Bot API Update JSON object into ('message'|'callback_query', adapter)."""
    if not isinstance(update, dict):
        return None, None
    raw_msg = update.get("message") or update.get("edited_message")
    if isinstance(raw_msg, dict) and (raw_msg.get("chat") or {}).get("id") is not None and (
        raw_msg.get("text") or raw_msg.get("caption") or raw_msg.get("document")
    ):
        return "message", BotApiMessage.from_raw(raw_msg, bot_token, http_cli)
    raw_cb = update.get("callback_query")
    if isinstance(raw_cb, dict):
        cb = BotApiCallbackQuery.from_raw(raw_cb, bot_token, http_cli)
        if cb is not None:
            return "callback_query", cb
    return None, None


async def bot_api_send_media_under_50mb(
    http_cli: httpx.AsyncClient,
    bot_token: str,
    chat_id: int,
    filepath: str,
    caption: str,
    is_audio: bool,
    title: str = "",
    duration: int = 0,
    width: int = 0,
    height: int = 0,
    thumb_path: Optional[str] = None,
) -> None:
    """Fallback Bot API upload for <=50MB files if MTProto lacks an unseen peer's access_hash."""
    plain_caption, caption_entities = await async_markdown_to_bot_api(caption)
    method = "sendAudio" if is_audio else "sendVideo"
    field = "audio" if is_audio else "video"
    url = f"https://api.telegram.org/bot{bot_token}/{method}"

    data_fields: dict[str, str] = {
        "chat_id": str(chat_id),
        "caption": plain_caption,
    }
    if caption_entities:
        data_fields["caption_entities"] = json.dumps(caption_entities)
    if duration > 0:
        data_fields["duration"] = str(duration)
    if is_audio and title:
        data_fields["title"] = title[:120]
    if not is_audio:
        data_fields["supports_streaming"] = "true"
        if width > 0:
            data_fields["width"] = str(width)
        if height > 0:
            data_fields["height"] = str(height)

    handles = []
    try:
        fh_media = open(filepath, "rb")
        handles.append(fh_media)
        files: dict[str, Any] = {
            field: (title[:64] + (".mp3" if is_audio else ".mp4") if title else os.path.basename(filepath), fh_media),
        }
        if thumb_path:
            try:
                fh_thumb = open(thumb_path, "rb")
                handles.append(fh_thumb)
                files["thumbnail"] = ("thumb.jpg", fh_thumb, "image/jpeg")
            except OSError:
                pass
        resp = await http_cli.post(url, data=data_fields, files=files, timeout=180.0)
        res_json = resp.json()
        if not res_json.get("ok"):
            raise RuntimeError(f"Bot API {method} failed: {res_json.get('description')}")
    finally:
        for h in handles:
            h.close()
