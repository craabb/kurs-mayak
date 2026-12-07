import json

from aiogram import Bot
from aiogram.client.session.aiohttp import AiohttpSession
from aiogram.client.telegram import TelegramAPIServer
from aiohttp import web
from aiohttp.test_utils import TestServer
import pytest_asyncio


@pytest_asyncio.fixture
async def telegram_api():
    """Receive real Bot API requests on loopback and record the submitted form fields."""
    requests = []
    token = "123456:TEST"

    async def handle(request):
        method = request.match_info["method"]
        fields = dict(await request.post())
        requests.append((method, fields))
        if method == "answerCallbackQuery":
            return web.json_response({"ok": True, "result": True})

        message = {
            "message_id": int(fields.get("message_id", len(requests))),
            "date": 1796292000,
            "chat": {"id": int(fields["chat_id"]), "type": "private"},
            "text": fields["text"],
        }
        if "reply_markup" in fields:
            message["reply_markup"] = json.loads(fields["reply_markup"])
        return web.json_response({"ok": True, "result": message})

    app = web.Application()
    app.router.add_post(
        f"/bot{token}/{{method:sendMessage|editMessageText|answerCallbackQuery}}", handle
    )
    async with TestServer(app) as server:
        api = TelegramAPIServer.from_base(str(server.make_url("/")))
        async with Bot(token, session=AiohttpSession(api=api, timeout=5)) as bot:
            yield bot, requests
