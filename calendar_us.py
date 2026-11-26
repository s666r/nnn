"""美东时间、美股 24H 交易日及 NYSE/NASDAQ 节假日判定模块。"""

import calendar
from datetime import date, datetime, timedelta, timezone
from typing import Dict, Optional, Tuple

try:
    from zoneinfo import ZoneInfo
except ImportError:
    ZoneInfo = None

BJ_TZ = timezone(timedelta(hours=8))


def now_bj(utc_now: Optional[datetime] = None) -> datetime:
    base = utc_now or datetime.now(tz=timezone.utc)
    return base.astimezone(BJ_TZ)


def now_bj_str(utc_now: Optional[datetime] = None) -> str:
    return now_bj(utc_now).strftime("%Y-%m-%d %H:%M:%S")


def _nth_weekday(year: int, month: int, weekday: int, n: int) -> date:
    """获取某年某月第 n 个星期几（weekday: 0=周一 ... 6=周日）。"""
    first = date(year, month, 1)
    offset = (weekday - first.weekday()) % 7
    return first + timedelta(days=offset + (n - 1) * 7)


def _last_weekday(year: int, month: int, weekday: int) -> date:
    """获取某年某月最后一个星期几。"""
    last_day = calendar.monthrange(year, month)[1]
    d = date(year, month, last_day)
    offset = (d.weekday() - weekday) % 7
    return d - timedelta(days=offset)


def _easter_sunday(year: int) -> date:
    """Meeus/Jones/Butcher 历法公式计算复活节。"""
    a = year % 19
    b = year // 100
    c = year % 100
    d = b // 4
    e = b % 4
    f = (b + 8) // 25
    g = (b - f + 1) // 3
    h = (19 * a + b - d - g + 15) % 30
    i = c // 4
    k = c % 4
    l = (32 + 2 * e + 2 * i - h - k) % 7
    m = (a + 11 * h + 22 * l) // 451
    month = (h + l - 7 * m + 114) // 31
    day = ((h + l - 7 * m + 114) % 31) + 1
    return date(year, month, day)


def _observed_holiday(year: int, month: int, day: int, observe_saturday: bool = True) -> Optional[date]:
    """按 NYSE 规则处理落于周末的法定节假日调休。"""
    d = date(year, month, day)
    if d.weekday() == 5:
        return d - timedelta(days=1) if observe_saturday else None
    if d.weekday() == 6:
        return d + timedelta(days=1)
    return d


def get_us_market_holidays(year: int) -> Dict[date, str]:
    """自动推算指定年份的 10 个 NYSE/NASDAQ 全天法定休市日。"""
    holidays: Dict[date, str] = {}

    def add(d: Optional[date], name: str) -> None:
        if d is not None:
            holidays[d] = name

    add(_observed_holiday(year, 1, 1, observe_saturday=False), "元旦")
    add(_nth_weekday(year, 1, 0, 3), "马丁路德金日")
    add(_nth_weekday(year, 2, 0, 3), "总统日")
    add(_easter_sunday(year) - timedelta(days=2), "耶稣受难日")
    add(_last_weekday(year, 5, 0), "阵亡将士纪念日")
    add(_observed_holiday(year, 6, 19, observe_saturday=True), "六月节")
    add(_observed_holiday(year, 7, 4, observe_saturday=True), "独立日")
    add(_nth_weekday(year, 9, 0, 1), "劳动节")
    add(_nth_weekday(year, 11, 3, 4), "感恩节")
    add(_observed_holiday(year, 12, 25, observe_saturday=True), "圣诞节")

    return holidays


def get_us_early_close_days(year: int) -> Dict[date, str]:
    """推算 NYSE/NASDAQ 常规提前收盘日（13:00 ET 收盘）。"""
    holidays = get_us_market_holidays(year)
    early_closes: Dict[date, str] = {}

    july3 = date(year, 7, 3)
    if july3.weekday() < 5 and july3 not in holidays:
        early_closes[july3] = "独立日前夕(13:00收盘)"

    black_friday = _nth_weekday(year, 11, 3, 4) + timedelta(days=1)
    early_closes[black_friday] = "感恩节次日(13:00收盘)"

    xmas_eve = date(year, 12, 24)
    if xmas_eve.weekday() < 5 and xmas_eve not in holidays:
        early_closes[xmas_eve] = "圣诞前夜(13:00收盘)"

    return early_closes


def now_us_eastern(utc_now: Optional[datetime] = None) -> datetime:
    """获取美东时间（优先 ZoneInfo，缺失 tzdata 时回退至纯公式 DST 计算）。"""
    base_utc = utc_now.astimezone(timezone.utc) if utc_now else datetime.now(tz=timezone.utc)
    if ZoneInfo is not None:
        try:
            return base_utc.astimezone(ZoneInfo("America/New_York"))
        except Exception:
            pass

    year = base_utc.year
    dst_start_date = _nth_weekday(year, 3, 6, 2)
    dst_end_date = _nth_weekday(year, 11, 6, 1)
    dst_start_utc = datetime(year, dst_start_date.month, dst_start_date.day, 7, 0, tzinfo=timezone.utc)
    dst_end_utc = datetime(year, dst_end_date.month, dst_end_date.day, 6, 0, tzinfo=timezone.utc)
    offset_hours = -4 if dst_start_utc <= base_utc < dst_end_utc else -5
    return base_utc.astimezone(timezone(timedelta(hours=offset_hours)))


def get_global_market_status(utc_now: Optional[datetime] = None) -> Tuple[bool, str]:
    """
    判定美股 24 小时交易体系当前是否处于全局休市：
    - 每个 24H 交易日 D 覆盖：美东 (D-1) 20:00 至 D 20:00。
    - 周末及法定假日返回 (True, 状态原因)；正常交易（含提前收盘提示）返回 (False, 状态说明)。
    """
    et_now = now_us_eastern(utc_now)
    effective_date = et_now.date() + timedelta(days=1) if et_now.hour >= 20 else et_now.date()

    if effective_date.weekday() in (5, 6):
        return True, "周末休市"

    holidays = get_us_market_holidays(effective_date.year)
    if effective_date in holidays:
        return True, f"节假日休市({holidays[effective_date]})"

    early_closes = get_us_early_close_days(effective_date.year)
    if effective_date in early_closes:
        return False, f"正常交易-{early_closes[effective_date]}"

    return False, "正常交易"


def format_uptime(elapsed_seconds: float) -> str:
    elapsed = int(max(0, elapsed_seconds))
    days, rem = divmod(elapsed, 86400)
    hours, rem = divmod(rem, 3600)
    minutes, seconds = divmod(rem, 60)
    if days > 0:
        return f"{days}天 {hours}小时 {minutes}分"
    if hours > 0:
        return f"{hours}小时 {minutes}分 {seconds}秒"
    return f"{minutes}分 {seconds}秒"
