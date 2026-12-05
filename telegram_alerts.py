"""Создание пороговых уведомлений и управление ими в Telegram."""

from collections.abc import Awaitable, Callable, Sequence
from contextlib import AbstractAsyncContextManager
from dataclasses import replace
from typing import cast
from uuid import UUID, uuid4

from aiogram import F, Router
from aiogram.dispatcher.event.bases import SkipHandler
from aiogram.enums import ChatType
from aiogram.types import CallbackQuery, InlineKeyboardMarkup, Message

from contracts import Alert, AlertCondition, AppError, AssetPair, DialogSession, ErrorCode
from conversion import parse_amount
from ports import SessionRepository
from services import AlertService
from telegram_menu import BACK, HOME, MENU, SECTIONS, STALE_BUTTON, screen, versioned_keyboard
from telegram_pair_selection import KIND, NEW_ALERT


type LoadAlertPairs = Callable[[Sequence[UUID]], Awaitable[Sequence[AssetPair]]]
type OpenAlertDialog = Callable[
    [int, int],
    AbstractAsyncContextManager[tuple[UUID | None, SessionRepository, AlertService, LoadAlertPairs]],
]
type Screen = tuple[str, InlineKeyboardMarkup]

ALERTS = "alerts"
THRESHOLD = "alerts:threshold"
LIST = "alerts:list"
DETAILS = "alerts:details"
ALERT_STATES = {ALERTS, THRESHOLD, LIST, DETAILS}
CONDITIONS: dict[AlertCondition, str] = {"ge": "≥", "le": "≤"}
TITLE = SECTIONS[ALERTS]
NAVIGATION = [("Назад", BACK), ("Главное меню", HOME)]
PAGE_SIZE = 6


def alert_setup_screen(session: DialogSession) -> Screen:
    if "pair_id" not in session.payload:
        buttons = [("Создать уведомление", NEW_ALERT), ("Мои уведомления", "a:list")]
        return TITLE, versioned_keyboard([*buttons, *NAVIGATION], session.version)

    base = session.payload["base_code"]
    quote = session.payload["quote_code"]
    text = f"{TITLE}\n{base}/{quote}"
    if session.state == THRESHOLD:
        symbol = CONDITIONS[cast(AlertCondition, session.payload["condition"])]
        text += f"\n\nВведите порог в {quote}. Уведомление сработает при переходе к курсу {symbol} порога."
        buttons = []
    else:
        text += "\n\nВыберите условие срабатывания"
        buttons = [("≥ Достиг или превысил", "a:ge"), ("≤ Достиг или опустился ниже", "a:le")]
    return text, versioned_keyboard([*buttons, *NAVIGATION], session.version)


def _status(alert: Alert) -> str:
    return "активно" if alert.active else "отключено"


def _description(alert: Alert, pair: AssetPair, *, threshold_limit: int) -> str:
    threshold = format(alert.threshold, "f")
    if "." in threshold:
        threshold = threshold.rstrip("0").rstrip(".")
    if len(threshold) > threshold_limit:
        threshold = f"≈{alert.threshold:.12E}"
    return f"{pair.base_code}/{pair.quote_code} {CONDITIONS[alert.condition]} {threshold.replace('.', ',')}"


def _not_found() -> AppError:
    return AppError(
        ErrorCode.NOT_FOUND, "Уведомление не найдено.", retryable=False, correlation_id=uuid4()
    )


async def _management_screen(
    session: DialogSession,
    alerts: Sequence[Alert],
    load_pairs: LoadAlertPairs,
    notice: str = "",
) -> Screen:
    if session.state == DETAILS:
        alert = next((item for item in alerts if str(item.id) == session.payload["alert_id"]), None)
        if alert is None:
            raise _not_found()
        (pair,) = await load_pairs([alert.pair_id])
        label, action = ("Отключить", "off") if alert.active else ("Включить", "on")
        buttons = [
            (label, f"a:{action}:{alert.id}"),
            ("Удалить", f"a:del:{alert.id}"),
        ]
        text = f"{TITLE}\n\n{_description(alert, pair, threshold_limit=3800)}\n{_status(alert).capitalize()}"
    else:
        page_count = max(1, (len(alerts) + PAGE_SIZE - 1) // PAGE_SIZE)
        page = min(cast(int, session.payload.get("page", 0)), page_count - 1)
        start = page * PAGE_SIZE
        visible = alerts[::-1][start:start + PAGE_SIZE]
        pairs = {pair.id: pair for pair in await load_pairs([alert.pair_id for alert in visible])}
        buttons = [
            (
                f"{_description(alert, pairs[alert.pair_id], threshold_limit=36)} · {_status(alert)}",
                f"a:view:{alert.id}",
            )
            for alert in visible
        ]
        if page > 0:
            buttons.append(("Предыдущая страница", f"a:page:{page - 1}"))
        if page + 1 < page_count:
            buttons.append(("Следующая страница", f"a:page:{page + 1}"))
        text = "Мои уведомления"
        if not alerts:
            text += "\n\nУ вас пока нет уведомлений."
        elif page_count > 1:
            text += f"\nСтраница {page + 1} из {page_count}"

    if notice:
        text += f"\n\n{notice}"
    return text, versioned_keyboard([*buttons, *NAVIGATION], session.version)


def create_alert_router(open_dialog: OpenAlertDialog) -> Router:
    router = Router(name="telegram_alerts")

    @router.callback_query(F.data.regexp(r"^(?:m:alerts:|a:|n:(?:back|home):)"))
    async def navigate(query: CallbackQuery) -> None:
        route, _, version = (query.data or "").rpartition(":")
        if route == NEW_ALERT:
            raise SkipHandler
        message = query.message
        if not isinstance(message, Message) or message.chat.type != ChatType.PRIVATE:
            await query.answer(STALE_BUTTON)
            return

        try:
            async with open_dialog(query.from_user.id, message.chat.id) as (actor, sessions, alerts, pairs):
                current = await sessions.get(actor) if actor is not None else None
                if route in (BACK, HOME) and not _handles_navigation(current, route):
                    raise SkipHandler
                if current is None or actor is None or version != str(current.version):
                    await query.answer(STALE_BUTTON)
                    return

                updated, notice = await _advance(current, route, alerts)
                if updated is None:
                    await query.answer(STALE_BUTTON)
                    return
                saved = await sessions.save(updated, expected_version=current.version)
                if saved.state in (LIST, DETAILS):
                    rows = await alerts.list(actor)
                    title, keyboard = await _management_screen(saved, rows, pairs, notice)
                elif saved.state == MENU:
                    title, keyboard = screen(saved)
                else:
                    title, keyboard = alert_setup_screen(saved)
        except AppError as error:
            await query.answer(error.user_message, show_alert=True)
            return

        await query.answer()
        await message.edit_text(title, reply_markup=keyboard)

    @router.message(F.chat.type == ChatType.PRIVATE, ~F.text.startswith("/"))
    async def enter_threshold(message: Message) -> None:
        if message.from_user is None:
            raise SkipHandler
        try:
            async with open_dialog(message.from_user.id, message.chat.id) as (actor, sessions, alerts, pairs):
                current = await sessions.get(actor) if actor is not None else None
                if current is None or actor is None or current.state != THRESHOLD:
                    raise SkipHandler
                created = await alerts.create(
                    actor,
                    UUID(str(current.payload["pair_id"])),
                    cast(AlertCondition, current.payload["condition"]),
                    parse_amount(message.text or ""),
                )
                rows = await alerts.list(actor)
                index = next(i for i, alert in enumerate(reversed(rows)) if alert.id == created.id)
                saved = await sessions.save(
                    replace(current, state=LIST, payload={"page": index // PAGE_SIZE}),
                    expected_version=current.version,
                )
                title, keyboard = await _management_screen(
                    saved, rows, pairs, "Уведомление создано."
                )
        except AppError as error:
            await message.answer(error.user_message)
            return

        await message.answer(title, reply_markup=keyboard)

    return router


def _handles_navigation(session: DialogSession | None, route: str) -> bool:
    if session is None:
        return False
    if session.state == KIND and session.payload.get("section") == ALERTS:
        return route == BACK
    if session.state == ALERTS and "pair_id" in session.payload:
        return False  # The pair selector owns navigation from the condition screen.
    return session.state in ALERT_STATES


async def _advance(
    session: DialogSession, route: str, alerts: AlertService
) -> tuple[DialogSession | None, str]:
    state, payload = session.state, session.payload
    if route == HOME or (route == BACK and state == ALERTS):
        return replace(session, state=MENU, payload={}), ""
    if (route == "m:alerts" and state == MENU) or (route == BACK and state in (KIND, LIST)):
        return replace(session, state=ALERTS, payload={}), ""
    if state == ALERTS:
        condition = route.removeprefix("a:")
        if route in ("a:ge", "a:le") and "pair_id" in payload:
            return replace(session, state=THRESHOLD, payload={**payload, "condition": condition}), ""
        if route == "a:list" and not payload:
            return replace(session, state=LIST), ""
    if route == BACK and state == THRESHOLD:
        return replace(
            session, state=ALERTS, payload={key: value for key, value in payload.items() if key != "condition"}
        ), ""
    if route == BACK and state == DETAILS:
        return replace(session, state=LIST, payload={"page": payload["page"]}), ""

    action, _, value = route.removeprefix("a:").partition(":")
    if state == LIST and action == "page" and value.isascii() and value.isdecimal():
        return replace(session, payload={"page": int(value)}), ""
    if state == LIST and action == "view":
        return replace(
            session, state=DETAILS, payload={"page": payload.get("page", 0), "alert_id": value}
        ), ""
    if state == DETAILS and action in ("on", "off", "del"):
        if value != payload["alert_id"]:
            raise _not_found()
        alert_id = UUID(value)
        if action == "del":
            await alerts.delete(session.user_id, alert_id)
            return replace(session, state=LIST, payload={"page": payload["page"]}), "Уведомление удалено."
        await alerts.set_active(session.user_id, alert_id, action == "on")
        return session, ""
    return None, ""
