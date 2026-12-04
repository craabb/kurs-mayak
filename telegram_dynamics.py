"""Выбор периода и отображение динамики курса в Telegram."""

from dataclasses import replace
from datetime import UTC, datetime
from decimal import Decimal, ROUND_HALF_UP
from uuid import UUID

from aiogram import F, Router
from aiogram.dispatcher.event.bases import SkipHandler
from aiogram.enums import ChatType
from aiogram.types import CallbackQuery, InlineKeyboardMarkup, Message

from contracts import AppError, DialogSession, DynamicsResult, HistoryDays
from services import DynamicsService
from telegram_menu import BACK, HOME, MENU, SECTIONS, STALE_BUTTON, OpenDialog, screen, versioned_keyboard


DYNAMICS = "dyn"
DYNAMICS_RESULT = "dyn:result"
PERIODS: dict[str, tuple[HistoryDays, str]] = {
    "d:1": (1, "1 день"),
    "d:7": (7, "7 дней"),
    "d:30": (30, "30 дней"),
}
DIRECTIONS = {"up": "рост", "down": "снижение", "unchanged": "без изменений"}
NAVIGATION = [("Назад", BACK), ("Главное меню", HOME)]
MAX_FRACTION_DIGITS = 8
MIN_DISPLAY_THRESHOLD = Decimal("0.00000001")


def _heading(session: DialogSession) -> str:
    return f"{SECTIONS[DYNAMICS]}\n{session.payload['base_code']}/{session.payload['quote_code']}"


def period_screen(
    session: DialogSession, *, notice: str = "Выберите период анализа"
) -> tuple[str, InlineKeyboardMarkup]:
    buttons = [(label, route) for route, (_, label) in PERIODS.items()]
    return f"{_heading(session)}\n\n{notice}", versioned_keyboard(
        [*buttons, *NAVIGATION], session.version
    )


def _first_8_frac_digits(abs_value: Decimal) -> str:
    text = format(abs_value, "f")
    if "." not in text:
        return "0" * MAX_FRACTION_DIGITS
    frac = text.split(".", 1)[1]
    return (frac + "0" * MAX_FRACTION_DIGITS)[:MAX_FRACTION_DIGITS]


def _single_value_scale(abs_value: Decimal) -> int:
    frac = _first_8_frac_digits(abs_value)
    nonzero = [idx for idx, digit in enumerate(frac, start=1) if digit != "0"]
    return nonzero[1] if len(nonzero) >= 2 else MAX_FRACTION_DIGITS


def _minmax_scale(minimum: Decimal, maximum: Decimal) -> int | None:
    if minimum == maximum:
        return None
    f_min = _first_8_frac_digits(abs(minimum))
    f_max = _first_8_frac_digits(abs(maximum))
    diff = [
        idx
        for idx, (d_min, d_max) in enumerate(zip(f_min, f_max), start=1)
        if d_min != d_max
    ]
    if len(diff) >= 2:
        return diff[1]
    if not diff and (abs(minimum) // 1) != (abs(maximum) // 1):
        return None
    return MAX_FRACTION_DIGITS


def _format_decimal(
    value: Decimal, *, signed: bool = False, decimals: int | None = None
) -> str:
    if value == 0:
        return "0"
    sign = "-" if value < 0 else ("+" if signed else "")
    abs_value = abs(value)
    if abs_value < MIN_DISPLAY_THRESHOLD:
        return f"{sign}Менее 0.00000001"
    scale = _single_value_scale(abs_value) if decimals is None else decimals
    rounded = abs_value.quantize(Decimal(1).scaleb(-scale), rounding=ROUND_HALF_UP)
    text = format(rounded, "f")
    if "." in text:
        text = text.rstrip("0").rstrip(".")
    return sign + text


def format_dynamics_value(value: Decimal, *, signed: bool = False) -> str:
    """Форматирует число динамики с округлением до первых двух ненулевых знаков после точки."""
    return _format_decimal(value, signed=signed)


def format_dynamics_minmax(minimum: Decimal, maximum: Decimal) -> tuple[str, str]:
    """Форматирует минимум и максимум до первых двух различающихся знаков после точки."""
    scale = _minmax_scale(minimum, maximum)
    return (
        _format_decimal(minimum, decimals=scale),
        _format_decimal(maximum, decimals=scale),
    )


def _format_time(value: datetime) -> str:
    utc = value.astimezone(UTC)
    return f"{utc:%d.%m.%Y} {utc.time().isoformat()} UTC"


def _result_screen(
    session: DialogSession, result: DynamicsResult, period_label: str
) -> tuple[str, InlineKeyboardMarkup]:
    currency = session.payload["quote_code"]
    min_text, max_text = format_dynamics_minmax(result.minimum, result.maximum)
    text = (
        f"{_heading(session)}\n"
        f"Период анализа: {period_label}\n\n"
        f"Изменение (Δ): {format_dynamics_value(result.absolute_change, signed=True)} {currency}\n"
        f"Изменение (Δ%): {format_dynamics_value(result.percent_change, signed=True)}%\n"
        f"Направление: {DIRECTIONS[result.direction]}\n"
        f"Минимум: {min_text} {currency}\n"
        f"Максимум: {max_text} {currency}\n\n"
        f"Фактическое начало: {_format_time(result.period_start)}\n"
        f"Фактический конец: {_format_time(result.period_end)}"
    )
    return text, versioned_keyboard(NAVIGATION, session.version)


def create_dynamics_router(open_dialog: OpenDialog, service: DynamicsService) -> Router:
    router = Router(name="telegram_dynamics")

    @router.callback_query(F.data.startswith("d:"))
    async def select_period(query: CallbackQuery) -> None:
        message = query.message
        route, _, version = (query.data or "").rpartition(":")
        period = PERIODS.get(route)
        if period is None or not isinstance(message, Message) or message.chat.type != ChatType.PRIVATE:
            await query.answer(STALE_BUTTON)
            return

        actor_id, chat_id = query.from_user.id, message.chat.id
        async with open_dialog(actor_id, chat_id, False) as (user_id, sessions):
            current = await sessions.get(user_id) if user_id is not None else None
        if (
            current is None
            or current.state != DYNAMICS
            or str(current.version) != version
            or "pair_id" not in current.payload
        ):
            await query.answer(STALE_BUTTON)
            return

        days, label = period
        error_message = ""
        try:
            result = await service.analyze(UUID(str(current.payload["pair_id"])), days)
        except AppError as error:
            result = None
            error_message = error.user_message

        # Расчёт читает историю в своей транзакции. За это время диалог мог измениться.
        saved = None
        try:
            async with open_dialog(actor_id, chat_id, False) as (user_id, sessions):
                latest = await sessions.get(user_id) if user_id is not None else None
                if latest == current:
                    state = DYNAMICS if result is None else DYNAMICS_RESULT
                    saved = await sessions.save(
                        replace(current, state=state), expected_version=current.version
                    )
        except AppError as error:
            await query.answer(error.user_message, show_alert=True)
            return

        if saved is None:
            await query.answer(STALE_BUTTON)
            return
        if result is None:
            title, keyboard = period_screen(saved, notice=error_message)
        else:
            title, keyboard = _result_screen(saved, result, label)
        await query.answer()
        await message.edit_text(title, reply_markup=keyboard)

    @router.callback_query(F.data.regexp(r"^n:(?:back|home):[0-9]+$"))
    async def navigate_result(query: CallbackQuery) -> None:
        message = query.message
        if not isinstance(message, Message) or message.chat.type != ChatType.PRIVATE:
            raise SkipHandler

        route, _, version = (query.data or "").rpartition(":")
        saved = None
        try:
            async with open_dialog(query.from_user.id, message.chat.id, False) as (user_id, sessions):
                current = await sessions.get(user_id) if user_id is not None else None
                if current is None or current.state != DYNAMICS_RESULT:
                    raise SkipHandler
                if str(current.version) == version:
                    updated = (
                        replace(current, state=MENU, payload={})
                        if route == HOME
                        else replace(current, state=DYNAMICS)
                    )
                    saved = await sessions.save(updated, expected_version=current.version)
        except AppError as error:
            await query.answer(error.user_message, show_alert=True)
            return

        if saved is None:
            await query.answer(STALE_BUTTON)
            return
        title, keyboard = screen(saved) if saved.state == MENU else period_screen(saved)
        await query.answer()
        await message.edit_text(title, reply_markup=keyboard)

    return router
