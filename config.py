"""配置加载、环境变量解析与启动校验模块。"""

from dataclasses import dataclass, field
import logging
import os
from pathlib import Path
from typing import Dict, List, Optional, Set


PLACEHOLDER_MARKERS = (
    "your_sender@163.com",
    "your_163_auth_code",
    "alert_receiver@example.com",
    "heartbeat_receiver@example.com",
)

DEFAULT_BINANCE_TO_YAHOO_OVERRIDES: Dict[str, str] = {
    "BBXUSDT": "BB",
    "BRKBUSDT": "BRK-B",
}


class ConfigError(ValueError):
    """配置校验失败异常。"""


def load_dotenv(env_path: Path) -> None:
    """加载 .env 文件到环境变量（不覆盖已存在的系统环境变量）。"""
    if not env_path.is_file():
        return

    with env_path.open("r", encoding="utf-8") as fh:
        for raw_line in fh:
            line = raw_line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            key, value = line.split("=", 1)
            key = key.strip()
            if not key:
                continue
            value = value.strip()
            if len(value) >= 2 and value[0] == value[-1] and value[0] in ('"', "'"):
                value = value[1:-1]
            os.environ.setdefault(key, value)


def _parse_csv(raw: str) -> List[str]:
    return [item.strip() for item in raw.split(",") if item.strip()]


def _parse_bool(raw: str, default: bool = False) -> bool:
    val = raw.strip().lower()
    if val in ("1", "true", "yes", "on"):
        return True
    if val in ("0", "false", "no", "off"):
        return False
    return default


def _parse_overrides(raw: str) -> Dict[str, str]:
    mapping = dict(DEFAULT_BINANCE_TO_YAHOO_OVERRIDES)
    for pair in _parse_csv(raw):
        if ":" not in pair:
            continue
        b_sym, y_sym = pair.split(":", 1)
        b_sym = b_sym.strip().upper()
        y_sym = y_sym.strip().upper()
        if b_sym and y_sym:
            mapping[b_sym] = y_sym
    return mapping


def _resolve_path(base_dir: Path, raw_path: str) -> Path:
    path = Path(raw_path.strip())
    return path if path.is_absolute() else (base_dir / path)


@dataclass
class Config:
    base_dir: Path
    smtp_host: str
    smtp_port: int
    smtp_user: str
    smtp_pass: str
    smtp_timeout_seconds: int
    alert_to_emails: List[str]
    heartbeat_to_emails: List[str]
    poll_interval_seconds: int
    normal_threshold_pct: float
    off_market_threshold_pct: float
    stale_quote_seconds: int
    alert_cooldown_seconds: int
    alert_repeat_cooldown_seconds: int
    alert_step_pct: float
    heartbeat_interval_seconds: int
    contract_refresh_seconds: int
    send_startup_heartbeat: bool
    binance_base_urls: List[str]
    binance_proxy: Optional[str]
    yahoo_proxy: Optional[str]
    yahoo_cache_file: Path
    yahoo_cache_ttl_seconds: int
    yahoo_price_stale_fallback_seconds: int
    health_alert_fail_seconds: int
    binance_to_yahoo_overrides: Dict[str, str]
    excluded_symbols: Set[str]
    data_dir: Path
    log_dir: Path
    state_file: Path
    log_level: str
    log_backup_days: int
    logger: logging.Logger = field(default_factory=lambda: logging.getLogger("bn_monitor"))

    @classmethod
    def from_env(cls, base_dir: Optional[Path] = None, env_file: Optional[Path] = None) -> "Config":
        root = (base_dir or Path(__file__).resolve().parent).resolve()
        load_dotenv(env_file or (root / ".env"))

        data_dir = _resolve_path(root, os.getenv("DATA_DIR", "data"))
        log_dir = _resolve_path(root, os.getenv("LOG_DIR", "logs"))

        alert_raw = os.getenv("ALERT_TO_EMAILS") or os.getenv("ALERT_TO_EMAIL", "")
        heartbeat_raw = os.getenv("HEARTBEAT_TO_EMAILS") or os.getenv("HEARTBEAT_TO_EMAIL", "")

        raw_urls = _parse_csv(
            os.getenv(
                "BINANCE_BASE_URLS",
                "https://www.cagxfucoftt.com,https://fapi.cagxfucoftt.com",
            )
        )
        binance_base_urls = [u.rstrip("/") for u in raw_urls]

        binance_proxy = os.getenv("BINANCE_PROXY", "").strip() or None
        yahoo_proxy = os.getenv("YAHOO_PROXY", "").strip() or None

        return cls(
            base_dir=root,
            smtp_host=os.getenv("SMTP_HOST", "smtp.163.com").strip(),
            smtp_port=int(os.getenv("SMTP_PORT", "465")),
            smtp_user=os.getenv("SMTP_USER", "").strip(),
            smtp_pass=os.getenv("SMTP_PASS", "").strip(),
            smtp_timeout_seconds=int(os.getenv("SMTP_TIMEOUT_SECONDS", "15")),
            alert_to_emails=_parse_csv(alert_raw),
            heartbeat_to_emails=_parse_csv(heartbeat_raw),
            poll_interval_seconds=int(os.getenv("POLL_INTERVAL", "15")),
            normal_threshold_pct=float(os.getenv("NORMAL_THRESHOLD_PCT", "10.0")),
            off_market_threshold_pct=float(os.getenv("OFF_MARKET_THRESHOLD_PCT", "30.0")),
            stale_quote_seconds=int(os.getenv("STALE_QUOTE_SECONDS", "7200")),
            alert_cooldown_seconds=int(os.getenv("ALERT_COOLDOWN_SECONDS", "1800")),
            alert_repeat_cooldown_seconds=int(os.getenv("ALERT_REPEAT_COOLDOWN_SECONDS", "7200")),
            alert_step_pct=float(os.getenv("ALERT_STEP_PCT", "5.0")),
            heartbeat_interval_seconds=int(os.getenv("HEARTBEAT_INTERVAL_SECONDS", "3600")),
            contract_refresh_seconds=int(os.getenv("CONTRACT_REFRESH_SECONDS", "21600")),
            send_startup_heartbeat=_parse_bool(os.getenv("SEND_STARTUP_HEARTBEAT", "true"), True),
            binance_base_urls=binance_base_urls,
            binance_proxy=binance_proxy,
            yahoo_proxy=yahoo_proxy,
            yahoo_cache_file=data_dir / "yahoo_ck_cache.json",
            yahoo_cache_ttl_seconds=int(os.getenv("YAHOO_CACHE_TTL_SECONDS", "21600")),
            yahoo_price_stale_fallback_seconds=int(
                os.getenv("YAHOO_PRICE_STALE_FALLBACK_SECONDS", "600")
            ),
            health_alert_fail_seconds=int(os.getenv("HEALTH_ALERT_FAIL_SECONDS", "180")),
            binance_to_yahoo_overrides=_parse_overrides(os.getenv("BINANCE_TO_YAHOO_OVERRIDES", "")),
            excluded_symbols={s.upper() for s in _parse_csv(os.getenv("EXCLUDED_SYMBOLS", ""))},
            data_dir=data_dir,
            log_dir=log_dir,
            state_file=data_dir / "monitor_state.json",
            log_level=os.getenv("LOG_LEVEL", "INFO").strip().upper(),
            log_backup_days=int(os.getenv("LOG_BACKUP_DAYS", "14")),
        )

    def ensure_directories(self) -> None:
        self.data_dir.mkdir(parents=True, exist_ok=True)
        self.log_dir.mkdir(parents=True, exist_ok=True)

    def validate(self) -> List[str]:
        """校验必填项、占位符与阈值范围，返回错误列表。"""
        errors: List[str] = []

        if not self.smtp_host:
            errors.append("SMTP_HOST 不能为空")
        if self.smtp_port <= 0 or self.smtp_port > 65535:
            errors.append(f"SMTP_PORT 非法: {self.smtp_port}")

        if not self.smtp_user or "@" not in self.smtp_user or self.smtp_user in PLACEHOLDER_MARKERS:
            errors.append("SMTP_USER 未配置或仍为默认占位邮箱")
        if not self.smtp_pass or self.smtp_pass in PLACEHOLDER_MARKERS:
            errors.append("SMTP_PASS 未配置或仍为默认占位授权码")

        for field_name, emails in (
            ("ALERT_TO_EMAILS", self.alert_to_emails),
            ("HEARTBEAT_TO_EMAILS", self.heartbeat_to_emails),
        ):
            if not emails:
                errors.append(f"{field_name} 不能为空")
                continue
            for addr in emails:
                if "@" not in addr or addr in PLACEHOLDER_MARKERS:
                    errors.append(f"{field_name} 包含无效或占位邮箱: {addr}")

        if not self.binance_base_urls:
            errors.append("BINANCE_BASE_URLS 不能为空")
        for url in self.binance_base_urls:
            if not (url.startswith("http://") or url.startswith("https://")):
                errors.append(f"BINANCE_BASE_URLS 包含非法 URL: {url}")

        if self.poll_interval_seconds < 1:
            errors.append("POLL_INTERVAL 必须 >= 1 秒")
        if self.normal_threshold_pct <= 0 or self.off_market_threshold_pct <= 0:
            errors.append("报警阈值 NORMAL_THRESHOLD_PCT / OFF_MARKET_THRESHOLD_PCT 必须 > 0")
        if self.alert_cooldown_seconds <= 0:
            errors.append("ALERT_COOLDOWN_SECONDS 必须 > 0")
        if self.alert_repeat_cooldown_seconds < self.alert_cooldown_seconds:
            errors.append("ALERT_REPEAT_COOLDOWN_SECONDS 不能小于 ALERT_COOLDOWN_SECONDS")

        return errors
