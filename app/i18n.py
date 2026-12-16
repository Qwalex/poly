"""Язык интерфейса. APP_LANG в .env: en (по умолчанию) или ru. Смена языка — после перезапуска.

В коде строки на английском. tr() подставляет русский, если выбран ru.
Ключи «рост» / «падение» и «Тренд 1 ч» в расчётах не переводятся: это данные, не подписи.
"""

from __future__ import annotations

import os
from pathlib import Path

_ENV_PATH = Path(__file__).resolve().parent.parent / ".env"


def _env_value(name: str) -> str:
    if not _ENV_PATH.is_file():
        return ""
    for line in _ENV_PATH.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        if key.strip() == name:
            return value.strip().strip('"').strip("'")
    return ""


def _resolve_lang() -> str:
    raw = (os.environ.get("APP_LANG") or _env_value("APP_LANG") or "en").strip().lower()
    if raw.startswith("ru"):
        return "ru"
    return "en"


LANG = _resolve_lang()

# Тихие пропуски: баннер и телеграм их не кричат. Обе формы, старые строки журнала тоже.
QUIET_SKIP_MARKS = ("master stop", "mode is off", "pause after a loss", "общий стоп", "режим выключен", "перерыв после поражения")

_SPAN_EN = {
    "15 мин": "15m",
    "1 ч": "1h",
    "4 ч": "4h",
    "24 ч": "24h",
    "1 д": "1d",
    "3 д": "3d",
    "7 д": "7d",
    "1м": "1m",
    "5м": "5m",
    "15м": "15m",
    "1ч": "1h",
    "4ч": "4h",
    "1д": "1d",
}

_RU: dict[str, str] = {
    "opening side, at {sec}s if it is still the favorite and at least {cents:.0f}¢ cheaper":
        "сторона первой цены, на {sec} с, если всё ещё фаворит и дешевле хотя бы на {cents:.0f}¢",
    "opening side, first touch between {lo} and {hi}s if it is still the favorite and at least {cents:.0f}¢ cheaper":
        "сторона первой цены, первое касание между {lo} и {hi} с, если всё ещё фаворит и дешевле хотя бы на {cents:.0f}¢",
    "5 minutes": "5 минут",
    "15 minutes": "15 минут",
    "1 hour": "1 час",
    "4 hours": "4 часа",
    "1 day": "1 день",
    "15m": "15 мин",
    "1h": "1 ч",
    "4h": "4 ч",
    "24h": "24 ч",
    "1d": "1 д",
    "3d": "3 д",
    "7d": "7 д",
    "1m": "1м",
    "5m": "5м",
    "gold": "золото",
    "Market": "Рынок",
    "History": "История",
    "Model": "Модель",
    "System": "Система",
    "market": "рынок",
    "system": "система",
    "according to the market": "по рынку",
    "according to history": "по истории",
    "according to the model": "по модели",
    "according to the system": "по системе",
    "according to Chainlink": "по Chainlink",
    "{n} h": "{n} ч",
    "{n} min": "{n} мин",
    "{n} s": "{n} с",
    "at the start": "на старте",
    "{when} before the start": "за {when} до старта",
    "{when} after the start": "через {when} после старта",
    "always buy the side more likely {by}": "всегда покупать сторону, которая вероятнее {by}",
    "buy Up only when it is more likely {by}": "покупать только Up, если он вероятнее {by}",
    "buy the likely side at {pct:.0f}% or higher {by}": "покупать вероятную сторону, если {by} она от {pct:.0f}%",
    "buy the likely side when it is at least {cents:.0f}¢ above the buy price {by}":
        "покупать вероятную сторону, если {by} её шанс выше цены покупки на {cents:.0f} ¢ и больше",
    "only if the {name} trend is up": "только если тренд {name}: рост",
    "only if the {name} trend is down": "только если тренд {name}: падение",
    "only with the {name} trend": "только по тренду {name}",
    "only against the {name} trend": "только против тренда {name}",
    "only up": "только рост",
    "only down": "только падение",
    "with the trend": "по тренду",
    "against the trend": "против тренда",
    "rise": "рост",
    "fall": "падение",
    "all windows": "все окна",
    "after {side}": "после {side}",
    "after {k} {side} in a row": "после {k} {side} подряд",
    "after {k}+ {side} in a row": "после {k}+ {side} подряд",
    "BTC over {span}: {direction}": "BTC за {span}: {direction}",
    "BTC over {span}: {direction}, {streak}": "BTC за {span}: {direction}, {streak}",
    "hour + streak": "час + серия",
    "streak": "серия",
    "No data": "Нет данных",
    "waiting for the market price and a forecast": "ждём цену рынка и прогноз",
    "Do not bet: too late": "Не ставить: поздно",
    "{left}s left, {side} price {price:.2f} — the outcome is almost settled, buying has no edge":
        "до конца {left} с, цена {side} {price:.2f} — исход почти решён, выгоды в покупке нет",
    "Buy {side}": "Купить {side}",
    "{basis}: {side} {pct:.1f}% versus price {price:.2f} — +{cents:.1f}¢ per share after the spread":
        "{basis}: {side} {pct:.1f}% против цены {price:.2f} — +{cents:.1f} ¢ на акцию после спреда",
    "; {side} is cheaper than its chance ({cents:+.1f}¢), but it is the less likely side — no underdog bets":
        "; {side} дешевле своих шансов ({cents:+.1f} ¢), но это менее вероятная сторона — на аутсайдера не ставим",
    "Do not bet: {side} is more likely, but the price already says so":
        "Не ставить: {side} вероятнее, но цена это учитывает",
    "{basis}: {pct:.1f}% for {side}, price {price:.2f} ({cents:+.1f}¢ per share) — you can guess it, you cannot expect to earn":
        "{basis}: {pct:.1f}% за {side}, цена {price:.2f} ({cents:+.1f} ¢ на акцию) — угадать можно, заработать в среднем нет",
    "Do not bet: about 50/50": "Не ставить: около 50/50",
    "{basis} {pct:.1f}%": "{basis} {pct:.1f}%",
    " for {side}, price {price:.2f} ({cents:+.1f}¢ per share)":
        " за {side}, цена {price:.2f} ({cents:+.1f} ¢ на акцию)",
    "Buy {side} — decision locked at {at}": "Купить {side} — решение принято в {at}",
    "at price {price} the edge was {was}; hold the bought share until the window ends":
        "по цене {price} ценность была {was}; купленную ставку держать до конца окна",
    "; edge now {cents:+.1f}¢": "; сейчас ценность {cents:+.1f} ¢",
    "; {side} is more likely now — the bet can lose": "; сейчас вероятнее {side} — ставка может проиграть",
    "Do not bet: no buy price": "Не ставить: нет цены покупки",
    "the side price did not arrive": "цена стороны не пришла",
    "; decision is locked until the window ends": "; решение зафиксировано до конца окна",
    "Maybe buy {side} — checking": "Возможно, купить {side} — проверяем",
    "{reason} — waiting for the next tick to confirm": "{reason} — ждём подтверждения на следующем тике",
    "{basis}: {side} is {pct:.1f}% now — the side changes only when the other reaches {level:.0f}%":
        "{basis}: сейчас {side} {pct:.1f}% — сторону сменим, только когда другая наберёт {level:.0f}%",
    "Wait for the entry: in {when}": "Ждать входа: через {when}",
    "strategy “{name}”": "стратегия «{name}»",
    "Do not bet: this strategy has no bet in this window": "Не ставить: по стратегии в этом окне ставки нет",
    "strategy “{name}” — the entry passed with no signal": "стратегия «{name}» — момент входа прошёл без сигнала",
    "Do not bet: the strategy rule is not met": "Не ставить: правило стратегии не выполнено",
    "Do not bet: the strategy trend is not met": "Не ставить: тренд стратегии не выполнен",
    "strategy “{name}” — {trend}": "стратегия «{name}» — {trend}",
    "Buy {side} by the strategy": "Купить {side} по стратегии",
    "“{name}”: {pct:.1f}% at price {ask:.2f}; test ROI {roi} on {n} bets":
        "«{name}»: {pct:.1f}% по цене {ask:.2f}; на проверке ROI {roi} на {n} ставках",
    "No advice": "Нет совета",
    "the advice calculation failed": "расчёт совета не удался",
    "no price cushion": "запаса в цене нет",
    "Up already moved {move:.2f}% in 30 min, price is {pull:.2f}% under the high":
        "Up за 30 мин уже прошёл {move:.2f}%, цена ниже максимума на {pull:.2f}%",
    "Down already moved {move:.2f}% in 30 min, price is {pull:.2f}% above the low":
        "Down за 30 мин уже прошёл {move:.2f}%, цена выше минимума на {pull:.2f}%",
    "No leader: no rule has 30 bets on the fit.": "Лидера нет: на подборе ни у одного правила нет 30 ставок.",
    "First selection": "Первый отбор",
    "Leader changed": "Лидер сменился",
    "Leader status changed": "Статус лидера сменился",
    "Split moved, same leader": "Отсечка сдвинулась, лидер тот же",
    "Sample grew, same leader": "Выборка выросла, лидер тот же",
    "Selection": "Отбор",
    "confirmed": "подтверждена",
    "on test": "на проверке",
    "{head}: “{label}”, {status}. Fit {train_n} bets, return {train_roi}, lower bound {train_lo}. Test {test_n} bets, return {test_roi}, lower bound {test_lo}. Windows {windows}.":
        "{head}: «{label}», {status}. Подбор {train_n} ставок, доходность {train_roi}, нижняя граница {train_lo}. Проверка {test_n} ставок, доходность {test_roi}, нижняя граница {test_lo}. Окон {windows}.",
    "unknown market": "неизвестный режим",
    "window not found": "окно не найдено",
    "mode: paper or live": "режим: бумага или живые",
    "progression: off, add, or multiply": "прогрессия: нет, прибавить или умножить",
    "base stake": "базовая ставка",
    "add amount": "прибавка",
    "cap": "потолок",
    "daily loss limit": "дневной лимит",
    "multiplier": "множитель",
    "price tolerance": "допуск цены",
    "{name}: a number is required": "{name}: нужно число",
    "base stake must be from 0.01 to 10000 $": "базовая ставка от 0.01 до 10000 $",
    "cap must be at least the base stake": "потолок не ниже базовой ставки",
    "add amount must be above zero": "прибавка больше нуля",
    "multiplier must be from 1.01 to 10": "множитель от 1.01 до 10",
    "daily loss limit must be above zero": "дневной лимит больше нуля",
    "price tolerance must be from 0 to 0.50": "допуск цены от 0 до 0.50",
    "pause after a loss": "перерыв после поражения",
    "pause after a loss must be from 0 to 168 hours": "перерыв после поражения от 0 до 168 часов",
    "pause after a loss, 0 is off": "0 — без перерыва, не больше 168 часов",
    "pause after a loss for {hours:.1f} h, {plan}": "перерыв после поражения ещё {hours:.1f} ч, {plan}",
    "Pause": "Пауза",
    "progression needs a cap at least the base stake": "при прогрессии нужен потолок не ниже базы",
    "running: yes or no": "запуск: да или нет",
    "master start": "общий запуск",
    "master stop": "общий стоп",
    "unknown mode": "неизвестный режим",
    "{tf}: daily score reset, was {before:.2f} $, limit −{limit:.2f} $":
        "{tf}: дневной счёт сброшен, было {before:.2f} $, лимит −{limit:.2f} $",
    "own key": "свой ключ",
    "Magic/email": "Magic/email",
    "Gnosis Safe": "Gnosis Safe",
    "deposit wallet": "депозитный кошелёк",
    ", wallet …{tail}": ", кошелёк …{tail}",
    "keys are not set": "ключи не заданы",
    "The .env file has no private key or wallet address. No bet was sent.":
        "В .env нет приватного ключа или адреса кошелька. Ставка не отправлялась.",
    "The .env file has no private key or wallet address. No order was placed.":
        "В .env нет приватного ключа или адреса кошелька. Ордер не ставился.",
    "Keys were rejected ({kind}{wallet}): {error}. No bet was sent.":
        "Ключи не подошли ({kind}{wallet}): {error}. Ставка не отправлялась.",
    "Keys work, signature type {sig} ({kind}){wallet}. Balance {balance:.2f} $.{allowance} No bet was sent.":
        "Ключи подходят, тип подписи {sig} ({kind}){wallet}. Баланс {balance:.2f} $.{allowance} Ставка не отправлялась.",
    "Balance was not read: {error}. No order was placed.":
        "Баланс не прочитан: {error}. Ордер не ставился.",
    "Polymarket balance {balance:.2f} $.": "Баланс Polymarket {balance:.2f} $.",
    " No order was placed.": " Ордер не ставился.",
    "POLYMARKET_PRIVATE_KEY must be a wallet private key: 64 hex characters, optional 0x prefix. A wallet address or an API key does not belong here. No bet was sent.":
        "POLYMARKET_PRIVATE_KEY должен быть приватным ключом кошелька: 64 шестнадцатеричных символа, в начале можно 0x. Адрес кошелька и API-ключ сюда не подходят. Ставка не отправлялась.",
    "{name} must be a wallet private key: 64 hex characters, optional 0x prefix. A wallet address or an API key does not belong here. No bet was sent.":
        "{name} должен быть приватным ключом кошелька: 64 шестнадцатеричных символа, в начале можно 0x. Адрес кошелька и API-ключ сюда не подходят. Ставка не отправлялась.",
    "POLYMARKET_FUNDER must be a wallet address: 0x and 40 hex characters. No bet was sent.":
        "POLYMARKET_FUNDER должен быть адресом кошелька: 0x и 40 шестнадцатеричных символов. Ставка не отправлялась.",
    "{name} must be a wallet address: 0x and 40 hex characters. No bet was sent.":
        "{name} должен быть адресом кошелька: 0x и 40 шестнадцатеричных символов. Ставка не отправлялась.",
    " No spending allowance, a live bet will not go through yet.":
        " Разрешения на списание нет, живая ставка пока не пройдёт.",
    " Spending is allowed.": " Разрешение на списание есть.",
    " Spending allowance {allowance:.2f} $.": " Разрешено списать {allowance:.2f} $.",
    "py-clob-client-v2 is not installed": "не установлен py-clob-client-v2",
    "no adds": "прибавок 0",
    "{n} adds, +{added:.2f} ${tail}": "{n} прибавок, +{added:.2f} ${tail}",
    "multiplier ×1": "множитель ×1",
    "{n} multiplies, ×{factor:g}{tail}": "{n} умножений, ×{factor:g}{tail}",
    "no progression": "без прогрессии",
    ", at the cap": ", у потолка",
    "planned {stake:.2f} $, {note}": "планировали {stake:.2f} $, {note}",
    "the order stayed on the book, it was not sent again: {error}":
        "ордер остался на бирже, повтор не отправлялся: {error}",
    "the order did not fill immediately and was cancelled": "ордер не исполнился сразу и отменён",
    "no sellers at the limit, the order was pulled": "по лимиту не было продавцов, заявка снята",
    "not enough shares at the limit for the whole amount, the order was pulled":
        "по лимиту не набралось акций на всю сумму, заявка снята",
    "the exchange reply could not be read, it was not sent again":
        "ответ биржи не разобран, повтор не отправлялся",
    "the exchange reported a fill without an amount, it was not sent again":
        "биржа сообщила исполнение без суммы, повтор не отправлялся",
    "did not fill immediately": "не исполнился сразу",
    "the exchange did not fill": "биржа не исполнила",
    "limit {limit:.2f} is outside (0, 1)": "лимит {limit:.2f} вне (0, 1)",
    "no ask in the book": "в стакане нет продажи",
    "a win at {price:.3f} is under 1 ¢": "победа по цене {price:.3f} меньше 1 ¢",
    "book {best:.2f} is worse than limit {limit:.2f}": "книга {best:.2f} хуже лимита {limit:.2f}",
    "depth up to the limit is {depth:.2f} $, need {stake:.2f} $":
        "в стакане до лимита {depth:.2f} $, нужно {stake:.2f} $",
    "stake {stake:.2f} $ is below the 1 $ market minimum": "ставка {stake:.2f} $ ниже минимума рынка 1 $",
    "balance {balance:.2f} $, need {stake:.2f} $": "на балансе {balance:.2f} $, нужно {stake:.2f} $",
    "no spending allowance": "нет разрешения на списание",
    "no reply, it was not sent again: {text}": "ответ не получен, повтор не отправлялся: {text}",
    "failed before send: {text}": "сбой до отправки: {text}",
    "alert price is outside (0, 1), {plan}": "цена уведомления вне (0, 1), {plan}",
    "alert side is not Up or Down, {plan}": "сторона уведомления не Up и не Down, {plan}",
    "master stop, {plan}": "общий стоп, {plan}",
    "mode is off, {plan}": "режим выключен, {plan}",
    "strategy is on test and only confirmed bets are on, {plan}":
        "стратегия на проверке, включено «только подтверждённые», {plan}",
    "stake {stake:.2f} $ is under 0.01, {note}": "ставка {stake:.2f} $ меньше 0.01, {note}",
    "stake {stake:.2f} $ is above the cap {cap:.2f} $, {note}":
        "ставка {stake:.2f} $ выше потолка {cap:.2f} $, {note}",
    "keys are not set, {plan}": "ключи не заданы, {plan}",
    "no token for the side, {plan}": "нет токена стороны, {plan}",
    "daily limit, {plan}": "дневной лимит, {plan}",
    "add 0, next {stake:.2f} $. Each loss +{step:.2f} $, a win clears the add":
        "прибавка 0, следующая {stake:.2f} $. Каждый проигрыш +{step:.2f} $, победа обнуляет прибавку",
    "add +{added:.2f} after {streak} losses in a row, next {stake:.2f} $, cap {cap:.2f} $. A win clears the add":
        "прибавка +{added:.2f} после {streak} проигрышей подряд, следующая {stake:.2f} $, потолок {cap:.2f} $. Победа обнуляет прибавку",
    "multiplier ×1, next {stake:.2f} $. Each loss ×{step:g}, a win returns ×1":
        "множитель ×1, следующая {stake:.2f} $. Каждый проигрыш ×{step:g}, победа возвращает ×1",
    "multiplier ×{factor:g} after {streak} losses in a row, next {stake:.2f} $, cap {cap:.2f} $. A win returns ×1":
        "множитель ×{factor:g} после {streak} проигрышей подряд, следующая {stake:.2f} $, потолок {cap:.2f} $. Победа возвращает ×1",
    "no progression, next {stake:.2f} $": "без прогрессии, следующая {stake:.2f} $",
    "none": "нет",
    "add stake": "прибавить",
    "multiply stake": "умножить",
    "filled": "исполнена",
    "not placed": "не сделана",
    "not filled": "не исполнена",
    "unconfirmed": "не подтверждена",
    "reserved": "резерв",
    "sent": "отправлена",
    "Base": "База",
    "Cap": "Потолок",
    "Daily limit": "Дневной лимит",
    "Price tolerance": "Допуск цены",
    "Add amount": "Прибавка",
    "Multiplier": "Множитель",
    "from 0.01 to 10000": "от 0.01 до 10000",
    "not below the base": "не ниже базы",
    "above zero, in dollars": "больше нуля, в долларах",
    "from 0 to 0.50 above the alert price": "от 0 до 0.50 сверх цены уведомления",
    "above zero": "больше нуля",
    "from 1.01 to 10": "от 1.01 до 10",
    "Signals": "Сигналы",
    "Bets and results": "Ставки и итоги",
    "Skipped turn": "Пропуск хода",
    "Strategy change": "Смена стратегии",
    "Collector stalled": "Сборщик застыл",
    "Auto-bet status": "Состояние автоставок",
    "pUSD balance on Polymarket": "Баланс pUSD на Polymarket",
    "Recent bets": "Последние ставки",
    "Strategy signals": "Сигналы стратегий",
    "What the bot does and does not do": "Что бот делает и чего не делает",
    "Master stop for auto-bets": "Общий стоп автоставок",
    "Yes": "Да",
    "Cancel": "Отмена",
    "on": "вкл",
    "stopped": "стоп",
    "off": "выключен",
    "exchange client is not installed": "клиент биржи не установлен",
    "exchange is unavailable": "биржа недоступна",
    "paper": "бумага",
    "live": "живые",
    "unsigned": "без подписи",
    "confirmed one": "подтверждена",
    "alert received {tf}: {side} at {ask:.2f}, probability {prob:.0f}%, “{label}”, {check}":
        "получено уведомление {tf}: {side} по {ask:.2f}, вероятность {prob:.0f}%, «{label}», {check}",
    "too many retries": "слишком много повторов",
    "the book did not answer, retry {n}": "стакан не ответил, повтор {n}",
    "{skip}, retry {n}, tolerance {slip:.2f}": "{skip}, повтор {n}, допуск {slip:.2f}",
    ", order retry {n} of {total}": ", повтор ордера {n} из {total}",
    "{tf}: bet sent, {plan}, limit {limit:.2f}{which}":
        "{tf}: ставка отправлена, {plan}, лимит {limit:.2f}{which}",
    "{tf}: no reply, it was not sent again, {plan}: {error}":
        "{tf}: ответ не получен, повтор не отправлялся, {plan}: {error}",
    "{reason}, order retry {n} of {total}, tolerance {slip:.2f}":
        "{reason}, повтор ордера {n} из {total}, допуск {slip:.2f}",
    "Not enough balance to keep trading. Account has {have:.2f} $, the bet needs {stake:.2f} $. Auto-bets are stopped.":
        "Баланса не достаточно для продолжения торговли. На счёте {have:.2f} $, для ставки нужно {stake:.2f} $. Автоставки остановлены.",
    "{reason}; retry was not sent: {why}": "{reason}; повтор не отправлен: {why}",
    "book unavailable: ": "стакан недоступен: ",
    "{tf}: bet not placed: {why}": "{tf}: ставка не сделана: {why}",
    "{tf}: bet not placed: {why}, {plan}": "{tf}: ставка не сделана: {why}, {plan}",
    "{tf}: filled for {stake:.2f} $ at {ask:.2f}, {shares:.4f} shares, paper, {note}":
        "{tf}: исполнена на {stake:.2f} $ по {ask:.2f}, {shares:.4f} акций, бумага, {note}",
    "{tf}: filled for {filled:.2f} $, planned {stake:.2f} $, {shares} shares at {price}, {note}":
        "{tf}: исполнена на {filled:.2f} $, поставлено {stake:.2f} $, {shares} акций по {price}, {note}",
    "{tf}: not filled, {plan}: {reason}": "{tf}: не исполнена, {plan}: {reason}",
    "won": "выиграла",
    "lost": "проиграла",
    "{tf} {word}: {sign} $, staked {filled:.2f} $, outcome {outcome}":
        "{tf} {word}: {sign} $, поставлено {filled:.2f} $, исход {outcome}",
    "{tf} turned off: daily result {pnl:.2f} $, limit −{limit:.2f} $":
        "{tf} выключен: дневной результат {pnl:.2f} $, лимит −{limit:.2f} $",
    "{label}: the journal has {windows} different windows — under {min_bets}, strategy conclusions are still thin":
        "{label}: в журнале {windows} разных окон — меньше {min_bets}, выводы по стратегиям пока ненадёжны",
    "{label}: no strategy has {min_bets} bets on the fit":
        "{label}: ни одна стратегия не набрала {min_bets} ставок на подборе",
    "{label}: {n} live forecasts with an outcome — too few to judge methods":
        "{label}: живых прогнозов с исходом {n} — мало для оценки методов",
    "{label}: the system is still a coin flip ({pct:.1f}% on {n})":
        "{label}: система пока не отличается от монетки ({pct:.1f}% на {n})",
    "{label}: the system is statistically better than a coin flip ({pct:.1f}% on {n})":
        "{label}: система статистически лучше монетки ({pct:.1f}% на {n})",
    "{label}: buying at the market price loses on average ({cents:+.1f}¢ per share)":
        "{label}: покупка по цене рынка в среднем убыточна ({cents:+.1f} ¢ на акцию)",
    "{label}: there is an edge over the bet price ({cents:+.1f}¢ per share)":
        "{label}: есть преимущество над ценой ставки ({cents:+.1f} ¢ на акцию)",
    "{label}: filter “{mode}” on “{base}” beats the same pair without a filter on the test (ROI {filt:+.1f}% vs {base_roi:+.1f}% on {n} bets)":
        "{label}: фильтр «{mode}» у «{base}» на проверке лучше той же связки без фильтра (ROI {filt:+.1f}% против {base_roi:+.1f}% на {n} ставках)",
    "{label}: the blended book has zero weights — on the fit no strategy with {min_bets}+ bets has a lower ROI bound above zero":
        "{label}: в общем учёте веса нулевые — на подборе ни одна стратегия с {min_bets}+ ставками не имеет нижней границы ROI выше нуля",
    "{label}: the weighted book keeps a lower ROI bound above zero on the test ({roi:+.1f}% on {n} windows)":
        "{label}: взвешенный счёт на проверке держит нижнюю границу ROI выше нуля ({roi:+.1f}% на {n} окнах)",
    "{label}: weights come from the fit ({n_strategies} strategies), test ROI is {roi:+.1f}% and the lower bound is not above zero yet":
        "{label}: веса заданы по подбору ({n_strategies} стратегий), на проверке общий ROI {roi:+.1f}% и нижняя граница ещё не выше нуля",
    "{label}: fit leader “{name}” keeps a lower ROI bound above zero on the test ({roi:+.1f}% on {n} bets)":
        "{label}: лидер подбора «{name}» на проверке держит нижнюю границу ROI выше нуля ({roi:+.1f}% на {n} ставках)",
    "{label}: fit leader “{name}” is not confirmed on the test yet (ROI {roi:+.1f}% on {n} bets)":
        "{label}: лидер подбора «{name}» на проверке ещё не подтверждён (ROI {roi:+.1f}% на {n} ставках)",
    "{label}: fit leader “{name}”, no test bets yet":
        "{label}: лидер подбора «{name}», на проверке ставок пока нет",
    "No market has a strategy with 30+ bets on different windows yet — conclusions are early":
        "Пока ни у одного режима нет стратегии с 30+ ставками на разных окнах — выводы предварительные",
    "The collector is writing.": "Сборщик пишет.",
    "The collector has not written a snapshot yet.": "Сборщик ещё не записал снимок.",
    "The collector has been quiet for {sec}s. The entry signal may not be saved.":
        "Сборщик молчит {sec} с. Сигнал на входе может не записаться.",
    "Auto-bet: {mode}, plan {amount}{extra}.": "Автоставка: {mode}, план {amount}{extra}.",
    "Auto-bet: this market is not served.": "Автоставка: режим не обслуживается.",
    "Auto-bet will not fire: master stop.": "Автоставка не выйдет: общий стоп.",
    "Auto-bet will not fire: the market is off.": "Автоставка не выйдет: режим выключен.",
    "Auto-bet will not fire: the daily limit is already used.": "Автоставка не выйдет: дневной лимит уже выбран.",
    "Auto-bet will not fire: only confirmed bets are on, and the signal is on test.":
        "Автоставка не выйдет: включено «только подтверждённые», сигнал на проверке.",
    "Auto-bet will not fire: live mode, keys are not set.": "Автоставка не выйдет: режим живой, ключи не заданы.",
    "{tf}: strategy “{now}”, {now_state}. Was: “{old}”, {old_state}.":
        "{tf}: стратегия «{now}», {now_state}. Было: «{old}», {old_state}.",
    "{tf}: {side} signal skipped. {reason}": "{tf}: сигнал {side} пропущен. {reason}",
    "Collector {tf} has not updated for {sec}s. The entry signal may not be saved, so the bet will not fire.":
        "Сборщик {tf} не обновляется {sec} с. Сигнал на входе может не записаться, ставка не выйдет.",
    "Collector {tf} is writing again.": "Сборщик {tf} снова пишет.",
    "Collector {tf} has not written a snapshot yet. The entry signal may not be saved, so the bet will not fire.":
        "Сборщик {tf} ещё не записал снимок. Сигнал на входе может не записаться, ставка не выйдет.",
    "yes": "да",
    "no": "нет",
    "running": "запуск",
    "keys are set": "ключи заданы",
    ", balance {amount}": ", баланс {amount}",
    ", exchange client is not installed": ", клиент биржи не установлен",
    ", exchange is unavailable": ", биржа недоступна",
    "Today: paper {paper}, live {live}": "Сегодня: бумага {paper}, живые {live}",
    "next {amount}": "след. {amount}",
    "today {pnl} of {limit}": "сегодня {pnl} из {limit}",
    "Master {state}": "Общий {state}",
    "hit": "угадан",
    "miss": "не угадан",
    "closed": "закрыт",
    "{left}s until the start": "до старта {left} с",
    "window is {sec}s in — the price may have moved": "окно идёт {sec} с, цена могла уйти",
    "window is {sec}s in": "окно идёт {sec} с",
    "alert result {ret}": "результат уведомления {ret}",
    "It will not retry on its own. Check the trade on Polymarket.":
        "Повтор сам не уйдёт. Проверьте сделку на Polymarket.",
    "The market stays off at midnight. Resetting the score does not turn it on.":
        "Режим выключен и в полночь сам не включится. Сброс счёта тоже не включает его.",
    "Stop": "Стоп",
    "Start": "Запуск",
    "Turn off": "Выключить",
    "Turn on": "Включить",
    "To paper": "На бумагу",
    "To live": "На живые",
    "Day limit": "Лимит дня",
    "Tolerance": "Допуск",
    "Progression: {prog}": "Прогрессия: {prog}",
    "Confirmed only: {value}": "Только подтверждённые: {value}",
    "Reset daily limit": "Сброс дневного лимита",
    "Market bets": "Ставки режима",
    "Back to status": "К состоянию",
    "Auto-bets: {state}": "Автоставки: {state}",
    ", streak {n}": ", серия {n}",
    "open {amount} {side}": "открыта {amount} {side}",
    "Bets": "Ставки",
    "Balance": "Баланс",
    "Keys": "Ключи",
    "Events": "События",
    "Notifications": "Уведомления",
    "Help": "Справка",
    "ETH SOL XRP gold": "ETH SOL XRP золото",
    "Refresh": "Обновить",
    "strategy is not calculated yet": "стратегия ещё не посчитана",
    "price {price} · probability {prob}": "цена {price} · вероятность {prob}",
    "window {span}": "окно {span}",
    "outcome {outcome}, signal {word}": "исход {outcome}, сигнал {word}",
    "Signal {tf}: buy {side}": "Сигнал {tf}: купить {side}",
    "Now {tf}: {side} {price} · {timing}": "Сейчас {tf}: {side} {price} · {timing}",
    " · limit used": " · лимит выбран",
    "Collector is quiet: {list}": "Сборщик молчит: {list}",
    "Unconfirmed: {n}. It will not retry on its own, check Polymarket.":
        "Неподтверждённые: {n}. Повтор сам не уйдёт, проверьте Polymarket.",
}


def tr(text: str, **kwargs) -> str:
    """Английский текст или его русский перевод. Плейсхолдеры — как в str.format."""
    if LANG == "ru":
        text = _RU.get(text, text)
    if kwargs:
        return text.format(**kwargs)
    return text


def span_label(name: str) -> str:
    """Подпись горизонта тренда. Ключ в базе («1 ч») не меняется."""
    return tr(_SPAN_EN.get(name, name))


def direction_label(direction: str | None) -> str:
    if direction == "рост":
        return tr("rise")
    if direction == "падение":
        return tr("fall")
    return direction or ""


def frame_title(frame: str) -> str:
    frame = str(frame).split("-")[-1]
    return {
        "5m": tr("5 minutes"),
        "15m": tr("15 minutes"),
        "1h": tr("1 hour"),
        "4h": tr("4 hours"),
        "1d": tr("1 day"),
    }.get(frame, frame)


def asset_title(asset: str) -> str:
    if asset == "xau":
        return tr("gold")
    return {"btc": "BTC", "eth": "ETH", "sol": "SOL", "xrp": "XRP"}.get(asset, str(asset).upper())


def market_label(tf) -> str:
    """Подпись режима для экрана и бота. Ключ режима не трогает."""
    key = tf.key if hasattr(tf, "key") else str(tf)
    if "-" in key:
        asset, frame = key.split("-", 1)
        return f"{asset_title(asset)}, {frame_title(frame)}"
    return frame_title(key)
