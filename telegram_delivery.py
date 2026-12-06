from datetime import UTC
from decimal import Decimal
from aiohttp import ClientConnectorError

from aiogram import Bot
from aiogram.exceptions import (
    ClientDecodeError,
    TelegramAPIError,
    TelegramBadRequest,
    TelegramConflictError,
    TelegramEntityTooLarge,
    TelegramForbiddenError,
    TelegramMigrateToChat,
    TelegramNotFound,
    TelegramRetryAfter,
    TelegramUnauthorizedError,
    TelegramNetworkError,
)

from contracts import TriggerEvent
from ports import DeliveryFailed, DeliveryRetry, DeliveryUncertain


def _display(value: Decimal) -> str:
    text = str(value)
    return (text if len(text) <= 120 else f"≈{value:.12E}").replace(".", ",")


class TelegramMessenger:
    def __init__(self, bot: Bot) -> None:
        self._bot = bot

    async def send_alert(self, event: TriggerEvent) -> int:
        base, quote = event.pair.base_code, event.pair.quote_code
        sign = {"ge": "≥", "le": "≤"}[event.condition]
        when = event.detected_at.astimezone(UTC).strftime("%d.%m.%Y %H:%M:%S UTC")
        message_text = (
            f"Сработало уведомление по {base}/{quote}\n"
            f"Курс: {_display(event.price)} {quote}\n"
            f"Условие: курс {sign} {_display(event.threshold)} {quote}\n"
            f"Время срабатывания: {when}"
        )
        try:
            message = await self._bot.send_message(
                chat_id=event.chat_id,
                text=message_text,
                parse_mode=None,
                request_timeout=10,
            )
        except TelegramRetryAfter as exc:
            raise DeliveryRetry(exc.retry_after) from None
        except (
            TelegramBadRequest, TelegramForbiddenError, TelegramNotFound,
            TelegramUnauthorizedError, TelegramConflictError,
            TelegramMigrateToChat, TelegramEntityTooLarge,
        ) as exc:
            raise DeliveryFailed(type(exc).__name__) from None
        except TelegramNetworkError as exc:
            cause = getattr(exc, "original", None) or exc.__cause__ or exc.__context__
            if isinstance(cause, ClientConnectorError):
                raise DeliveryRetry(5, code="TelegramConnectFailed") from None
            raise DeliveryUncertain(type(exc).__name__) from None
        except (TelegramAPIError, ClientDecodeError, TimeoutError) as exc:
            raise DeliveryUncertain(type(exc).__name__) from None

        if message.message_id <= 0:
            raise DeliveryUncertain("NoConfirmedMessageId")
        return message.message_id