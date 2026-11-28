"""Режимы рынков BTC Up/Down: 5 минут, 15 минут, 1 час, 4 часа, 1 день.

У каждого режима своя серия Polymarket, своя база и свои параметры модели и стратегий. Окна 5m/15m/1h
идут ровной сеткой от полуночи UTC. Четырёхчасовое окно — по часам Нью-Йорка (00:00, 04:00, …, 20:00),
поэтому в дни перевода часов слот 00:00–04:00 длится 3 или 5 часов. Дневное окно — от полудня до полудня
по Нью-Йорку и в те же дни длится 23 или 25 часов.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, time as dtime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

DATA_DIR = Path(__file__).resolve().parent.parent / "data"
NEW_YORK = ZoneInfo("America/New_York")


@dataclass(frozen=True)
class Timeframe:
    key: str
    label: str
    window: int               # номинальная длина окна, с
    series_slug: str
    series_id: int
    slug_prefix: str          # slug окна = префикс + unix-время старта
    series_start: int         # первое окно, которое берём в историю
    new_format_from: int      # с этого старта slug = префикс + старт; раньше — текстовые slug (по свечам Binance)
    bar: int                  # длина бара для признаков модели, с
    checkpoints: tuple        # моменты окна (с от старта), в которые учится модель
    test_days: int            # последние дни — проверка модели
    min_windows: int          # меньше окон с исходом — модель не обучается
    entries: tuple            # моменты входа стратегий, с от старта
    db_name: str
    crypto_price_variant: str | None = None  # запасная цена старта из polymarket.com/api/crypto/crypto-price
    noon_et: bool = False     # окно от полудня до полудня по Нью-Йорку
    et_step_hours: int = 0    # шаг сетки в часах Нью-Йорка; 0 — ровная сетка от полуночи UTC
    # 0 — RSI, Боллинджер и MACD на тех же барах, что и ход цены.
    # На часе и дне шаг длиннее: индикатор смотрит режим, а не шум внутри окна.
    indicator_bar: int = 0
    # Фильтры стратегий: подпись и длина в минутах. На 5m/15m это 1 и 4 часа.
    trend_spans: tuple = (("1 ч", 60), ("4 ч", 240))
    # Что показать в «Тренд BTC» и записать в снимок уведомления.
    context_spans: tuple = (("15 мин", 15), ("1 ч", 60), ("4 ч", 240), ("24 ч", 1440))
    # Условия «в похожих окнах». 15 минут туда не входят.
    hint_spans: tuple = (("1 ч", 60), ("4 ч", 240), ("24 ч", 1440))

    @property
    def db_path(self) -> Path:
        return DATA_DIR / self.db_name

    @property
    def windows_per_day(self) -> float:
        return 86400 / self.window

    def window_start(self, ts: float) -> int:
        if self.noon_et:
            local = datetime.fromtimestamp(int(ts), NEW_YORK)
            day = local.date() if local.hour >= 12 else local.date() - timedelta(days=1)
            return self._noon(day)
        if self.et_step_hours:
            return self._et_start(int(ts))
        return int(ts) // self.window * self.window

    def next_start(self, start: int) -> int:
        if self.noon_et:
            return self._noon(datetime.fromtimestamp(start, NEW_YORK).date() + timedelta(days=1))
        if self.et_step_hours:
            return self._et_shift(start, self.et_step_hours)
        return start + self.window

    def prev_start(self, start: int) -> int:
        if self.noon_et:
            return self._noon(datetime.fromtimestamp(start, NEW_YORK).date() - timedelta(days=1))
        if self.et_step_hours:
            return self._et_shift(start, -self.et_step_hours)
        return start - self.window

    def starts(self, from_ts: int, to_ts: int) -> list[int]:
        """Старты окон в [from_ts, to_ts)."""
        st = self.window_start(from_ts)
        if st < from_ts:
            st = self.next_start(st)
        out = []
        while st < to_ts:
            out.append(st)
            st = self.next_start(st)
        return out

    def slug_for(self, start: int) -> str:
        return f"{self.slug_prefix}{start}"

    def info(self) -> dict:
        from app.i18n import market_label
        return {"key": self.key, "label": market_label(self), "window": self.window, "test_days": self.test_days}

    @property
    def indicator_seconds(self) -> int:
        return self.indicator_bar or self.bar

    def history_pad(self) -> int:
        """Секунд свечей до первого окна, чтобы самый длинный тренд режима уже был посчитан."""
        minutes = max(m for _, m in (*self.trend_spans, *self.context_spans, *self.hint_spans))
        return minutes * 60 + 180

    def _et_start(self, ts: int) -> int:
        local = datetime.fromtimestamp(ts, NEW_YORK)
        hour = (local.hour // self.et_step_hours) * self.et_step_hours
        return int(local.replace(hour=hour, minute=0, second=0, microsecond=0).timestamp())

    def _et_shift(self, start: int, hours: int) -> int:
        """Следующая или предыдущая граница по часам Нью-Йорка, не по абсолютным секундам."""
        local = datetime.fromtimestamp(start, NEW_YORK)
        hour = local.hour + hours
        day = local.date()
        while hour >= 24:
            day += timedelta(days=1)
            hour -= 24
        while hour < 0:
            day -= timedelta(days=1)
            hour += 24
        return int(datetime.combine(day, dtime(hour=hour), NEW_YORK).timestamp())

    @staticmethod
    def _noon(day) -> int:
        return int(datetime.combine(day, dtime(12), NEW_YORK).timestamp())


TF_5M = Timeframe(
    key="5m", label="5 минут", window=300,
    series_slug="btc-up-or-down-5m", series_id=10684, slug_prefix="btc-updown-5m-",
    # Серия создана 2025-11-21; раньше окон нет.
    series_start=1763683200, new_format_from=1763683200,
    bar=60, checkpoints=(0, 60, 120, 180, 240), test_days=7, min_windows=500,
    entries=(-120, -60, -30, -10, 0, 10, 30, 60, 120, 180, 240),
    db_name="polyhistory.sqlite", crypto_price_variant="fiveminute",
)

TF_15M = Timeframe(
    key="15m", label="15 минут", window=900,
    series_slug="btc-up-or-down-15m", series_id=10192, slug_prefix="btc-updown-15m-",
    # До 2025-10-17 12:30 UTC slug были вида btc-up-or-down-15m-…; их не берём.
    series_start=1760704200, new_format_from=1760704200,
    bar=180, checkpoints=(0, 180, 360, 540, 720), test_days=14, min_windows=500,
    entries=(-300, -120, -60, -30, -10, 0, 10, 30, 60, 120, 300, 600),
    db_name="polyhistory-15m.sqlite",
)

TF_1H = Timeframe(
    key="1h", label="1 час", window=3600,
    series_slug="btc-up-or-down-hourly", series_id=10114, slug_prefix="btc-updown-1h-",
    # Серия с конца мая 2025; до 2026-11-18 рынки резолвились по часовой свече Binance.
    series_start=1748390400, new_format_from=1794960000,
    bar=720, checkpoints=(0, 720, 1440, 2160, 2880), test_days=30, min_windows=500,
    entries=(-600, -300, -120, -60, -10, 0, 10, 60, 300, 600, 1200, 1800, 2700),
    db_name="polyhistory-1h.sqlite",
    # Часовой рынок: RSI/EMA/MACD по часовым свечам, тренд — 4 часа и сутки, не ход самого часа.
    indicator_bar=3600,
    trend_spans=(("4 ч", 240), ("24 ч", 1440)),
    context_spans=(("4 ч", 240), ("24 ч", 1440), ("3 д", 3 * 1440)),
    hint_spans=(("4 ч", 240), ("24 ч", 1440), ("3 д", 3 * 1440)),
)

TF_4H = Timeframe(
    key="4h", label="4 часа", window=14400,
    series_slug="btc-up-or-down-4h", series_id=10331, slug_prefix="btc-updown-4h-",
    # Серия с 15 октября 2025, slug сразу числовой. Окна по часам Нью-Йорка, не от полуночи UTC.
    series_start=1760515200, new_format_from=1760515200,
    bar=2880, checkpoints=(0, 2880, 5760, 8640, 11520), test_days=60, min_windows=500,
    entries=(-3600, -600, -60, -10, 0, 60, 300, 900, 1800, 3600, 7200, 10800),
    db_name="polyhistory-4h.sqlite", et_step_hours=4,
    # Четыре часа: RSI/EMA/MACD по четырёхчасовым свечам, тренд — сутки и 3 дня, не ход самого окна.
    indicator_bar=14400,
    trend_spans=(("24 ч", 1440), ("3 д", 3 * 1440)),
    context_spans=(("24 ч", 1440), ("3 д", 3 * 1440)),
    hint_spans=(("24 ч", 1440), ("3 д", 3 * 1440)),
)

TF_1D = Timeframe(
    key="1d", label="1 день", window=86400,
    series_slug="btc-up-or-down-daily", series_id=41, slug_prefix="btc-updown-1d-",
    # Серия с марта 2025; до 2026-11-18 рынки резолвились по минутной свече Binance в полдень по Нью-Йорку.
    series_start=1741881600, new_format_from=1795021200,
    bar=3600, checkpoints=(0, 14400, 28800, 43200, 57600, 72000), test_days=120, min_windows=200,
    entries=(-3600, -600, -60, -10, 0, 60, 600, 3600, 14400, 28800, 43200, 64800),
    db_name="polyhistory-1d.sqlite", noon_et=True,
    # Дневной рынок: RSI/EMA/MACD по дневным свечам, тренд — 3 и 7 дней.
    indicator_bar=86400,
    trend_spans=(("3 д", 3 * 1440), ("7 д", 7 * 1440)),
    context_spans=(("1 д", 1440), ("3 д", 3 * 1440), ("7 д", 7 * 1440)),
    hint_spans=(("1 д", 1440), ("3 д", 3 * 1440), ("7 д", 7 * 1440)),
)

TIMEFRAMES: dict[str, Timeframe] = {tf.key: tf for tf in (TF_5M, TF_15M, TF_1H, TF_4H, TF_1D)}
TF_PATTERN = "^(" + "|".join(TIMEFRAMES) + ")$"
TF_OR_ALL = "^(" + "|".join((*TIMEFRAMES, "all")) + ")$"
