from contextlib import asynccontextmanager
from dataclasses import replace
from decimal import Decimal
from unittest.mock import AsyncMock
from uuid import UUID, uuid4

import pytest
from aiogram.methods import SendMessage

import bot
from application import UuidGenerator
from contracts import DialogSession
from telegram_alerts import ALERTS, LIST, THRESHOLD
from telegram_menu import MENU, STALE_BUTTON
from telegram_pair_selection import QUOTE
from test_alerts import setup_service
from test_pair_selection import application_dispatcher, choices, rendered, scenario


@pytest.fixture
def alert_flow(scenario, application_dispatcher, monkeypatch):
    _, _, uow, rows = setup_service()
    pairs = {pair.id: pair for pair in scenario.pairs}
    uow.quotes.get_pair.side_effect = pairs.get

    @asynccontextmanager
    async def open_uow():
        yield uow

    monkeypatch.setattr(bot, "build_open_uow", lambda _: open_uow)
    monkeypatch.setattr(
        bot, "list_pairs_by_id", AsyncMock(side_effect=lambda _, ids: [pairs[id_] for id_ in ids])
    )
    application_dispatcher(alert_ids=UuidGenerator())
    return scenario, rows


async def start_creation(scenario, kind, base, quote, condition):
    assert choices(await scenario.click("m:alerts"))[:2] == ["Создать уведомление", "Мои уведомления"]
    assert choices(await scenario.click("a:new"))[:2] == ["Валютная", "Криптовалютная"]
    await scenario.click(f"k:{kind}")
    await scenario.click(f"b:{base}")
    assert choices(await scenario.click(f"q:{quote}"))[:2] == [
        "≥ Достиг или превысил", "≤ Достиг или опустился ниже"
    ]
    assert f"Введите порог в {quote}" in rendered(await scenario.click(f"a:{condition}")).text


async def send(scenario, text):
    scenario.network.reset_mock()
    await scenario.command(text)
    return next(
        call.args[1] for call in scenario.network.await_args_list
        if isinstance(call.args[1], SendMessage)
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "kind,base,quote,condition,symbol",
    [("fiat", "EUR", "RUB", "ge", "≥"), ("crypto", "BTC", "USD", "le", "≤")],
)
async def test_alert_is_active_and_can_be_reached_from_menu(alert_flow, kind, base, quote, condition, symbol):
    scenario, rows = alert_flow
    await start_creation(scenario, kind, base, quote, condition)
    for value, error in [
        ("abc", "Введите числовое значение"),
        ("NaN", "Введите числовое значение"),
        ("0", "Значение должно быть больше нуля"),
        ("-1", "Значение должно быть больше нуля"),
    ]:
        assert error in (await send(scenario, value)).text
        assert scenario.current.state == THRESHOLD
        assert not rows

    result = await send(scenario, " 123,456789012 ")
    assert "Уведомление создано" in result.text
    assert scenario.current.state == LIST
    (alert,) = rows.values()
    assert alert.active and alert.condition == condition and alert.threshold == Decimal("123.456789012")
    label = f"{base}/{quote} {symbol} 123,456789012 · активно"
    assert result.reply_markup.inline_keyboard[0][0].text == label
    await scenario.click("n:home")
    await scenario.click("m:alerts")
    assert label in choices(await scenario.click("a:list"))


@pytest.mark.asyncio
async def test_only_owner_can_manage_an_alert_and_old_buttons_are_rejected(alert_flow):
    scenario, rows = alert_flow
    await start_creation(scenario, "crypto", "BTC", "USD", "ge")
    await send(scenario, "10.5")
    actor, stranger = UUID(int=1), UUID(int=2)
    (_, alert_id), = rows
    scenario.dialogs.sessions[stranger] = DialogSession(stranger, MENU, {}, 1)
    await scenario.click("m:alerts", actor=2)
    assert "У вас пока нет уведомлений" in rendered(await scenario.click("a:list", actor=2)).text
    foreign = await scenario.click(f"a:view:{alert_id}", actor=2)
    assert foreign[0].text == "Уведомление не найдено."
    assert scenario.dialogs.sessions[stranger].state == LIST
    own_id = uuid4()
    rows[stranger, own_id] = replace(rows[actor, alert_id], id=own_id, user_id=stranger)
    assert "Отключить" in choices(await scenario.click(f"a:view:{own_id}", actor=2))

    details = await scenario.click(f"a:view:{alert_id}")
    assert choices(details) == ["Отключить", "Удалить", "Назад", "Главное меню"]
    for action in ("on", "off", "del"):
        foreign = await scenario.click(f"a:{action}:{alert_id}", actor=2)
        assert foreign[0].text == "Уведомление не найдено."
    assert rows[actor, alert_id].active

    version = scenario.current.version
    disabled = await scenario.click(f"a:off:{alert_id}")
    assert "Отключено" in rendered(disabled).text and "Включить" in choices(disabled)
    assert not rows[actor, alert_id].active
    enabled = await scenario.click(f"a:on:{alert_id}")
    assert "Активно" in rendered(enabled).text and rows[actor, alert_id].active
    assert (await scenario.click(f"a:off:{alert_id}", version=version))[0].text == STALE_BUTTON
    deleted = await scenario.click(f"a:del:{alert_id}")
    assert "Уведомление удалено" in rendered(deleted).text
    assert list(rows) == [(stranger, own_id)]


@pytest.mark.asyncio
async def test_back_and_cancel_leave_no_draft_alert(alert_flow):
    scenario, rows = alert_flow
    await start_creation(scenario, "crypto", "ETH", "EUR", "le")
    await scenario.click("n:back")
    assert scenario.current.state == ALERTS and "condition" not in scenario.current.payload
    await scenario.click("n:back")
    assert scenario.current.state == QUOTE
    for _ in range(3):
        await scenario.click("n:back")
    assert scenario.current.state == ALERTS and not scenario.current.payload
    await scenario.click("n:home")
    await start_creation(scenario, "crypto", "ETH", "EUR", "le")
    assert (await send(scenario, "/cancel")).text == "Главное меню"
    assert scenario.current.state == MENU and not rows
