"""币安镜像站美股永续合约客户端（支持多端点自动切换与双价采集）。"""

from dataclasses import dataclass
import logging
import time
from typing import Dict, List, Optional, Set, Tuple

import requests


@dataclass
class BinanceQuote:
    binance_sym: str
    yahoo_sym: str
    last_price: float
    mark_price: Optional[float] = None


def binance_to_yahoo_symbol(
    binance_sym: str,
    overrides: Dict[str, str],
    base_asset: str = "",
) -> str:
    """将币安合约代码映射为 Yahoo 股票代码。"""
    sym = binance_sym.upper()
    if sym in overrides:
        return overrides[sym]
    if sym.endswith("USDT") and len(sym) > 4:
        return sym[:-4]
    if base_asset:
        return base_asset.upper()
    return sym


class BinanceMirrorClient:
    def __init__(
        self,
        base_urls: List[str],
        overrides: Dict[str, str],
        excluded_symbols: Optional[Set[str]] = None,
        proxy: Optional[str] = None,
        timeout: Tuple[float, float] = (3.0, 6.0),
        logger: Optional[logging.Logger] = None,
    ):
        self.base_urls = [u.rstrip("/") for u in base_urls if u.strip()]
        self.overrides = {k.upper(): v.upper() for k, v in overrides.items()}
        self.excluded_symbols = {s.upper() for s in (excluded_symbols or set())}
        self.timeout = timeout
        self.logger = logger or logging.getLogger("bn_monitor")

        self.session = requests.Session()
        # 默认直连镜像站，不读取宿主机代理环境变量；如显式配置代理再启用
        self.session.trust_env = False
        if proxy:
            self.session.proxies.update({"http": proxy, "https": proxy})
        self.session.headers.update({
            "User-Agent": (
                "Mozilla/5.0 (X11; Linux x86_64) "
                "AppleWebKit/537.36 (KHTML, like Gecko) "
                "Chrome/131.0.0.0 Safari/537.36"
            )
        })

        self.base_url: Optional[str] = None
        # 映射关系: {币安合约代码: Yahoo股票代码}
        self.active_contracts: Dict[str, str] = {}
        self.newly_discovered_contracts: Dict[str, str] = {}
        self._has_initialized = False
        self._consecutive_failures = 0
        self._last_failover_mono = 0.0
        self._premium_index_supported = True

    def _ordered_candidates(self, prefer_different: bool) -> List[str]:
        if not prefer_different or not self.base_url or self.base_url not in self.base_urls:
            return list(self.base_urls)
        others = [u for u in self.base_urls if u != self.base_url]
        return others + [self.base_url]

    def resolve_working_endpoint(self, prefer_different: bool = False) -> bool:
        """探测可用镜像站并自动发现所有处于 TRADING 状态的美股永续合约。"""
        for base_url in self._ordered_candidates(prefer_different):
            test_url = f"{base_url}/fapi/v1/exchangeInfo"
            self.logger.info("[Binance] 探测接口地址: %s", test_url)
            try:
                resp = self.session.get(test_url, timeout=self.timeout)
                if resp.status_code == 451:
                    self.logger.warning("[Binance] %s 返回 451 地区限制", base_url)
                    continue
                if resp.status_code != 200:
                    self.logger.warning("[Binance] %s 返回 HTTP %s", base_url, resp.status_code)
                    continue

                content_type = resp.headers.get("Content-Type", "")
                if "application/json" not in content_type.lower():
                    self.logger.warning(
                        "[Binance] %s 未返回 JSON (Content-Type=%s)，跳过",
                        base_url,
                        content_type,
                    )
                    continue

                info = resp.json()
                symbols_payload = info.get("symbols")
                if not isinstance(symbols_payload, list) or not symbols_payload:
                    self.logger.warning("[Binance] %s exchangeInfo symbols 为空，跳过", base_url)
                    continue

                active: Dict[str, str] = {}
                for item in symbols_payload:
                    b_sym = str(item.get("symbol", "")).upper()
                    if not b_sym:
                        continue
                    if (
                        item.get("contractType") == "TRADIFI_PERPETUAL"
                        and item.get("underlyingType") == "EQUITY"
                        and item.get("status") == "TRADING"
                    ):
                        y_sym = binance_to_yahoo_symbol(
                            b_sym,
                            self.overrides,
                            base_asset=str(item.get("baseAsset", "")),
                        )
                        if b_sym in self.excluded_symbols or y_sym in self.excluded_symbols:
                            continue
                        active[b_sym] = y_sym

                if self._has_initialized:
                    added = {
                        b_sym: y_sym
                        for b_sym, y_sym in active.items()
                        if b_sym not in self.active_contracts
                    }
                    if added:
                        self.newly_discovered_contracts.update(added)
                        self.logger.info("[Binance] 自动发现新上线美股合约: %s", added)
                else:
                    self._has_initialized = True

                self.base_url = base_url
                self.active_contracts = active
                self._consecutive_failures = 0
                self._premium_index_supported = True
                self.logger.info(
                    "[Binance] 连接成功 (%s)，自动发现可用美股合约 %d 个",
                    base_url,
                    len(active),
                )
                return True

            except Exception as exc:
                self.logger.warning("[Binance] 探测 %s 异常: %s", base_url, exc)

        return False

    def _try_failover(self, force: bool = False) -> bool:
        now_mono = time.monotonic()
        if not force and (now_mono - self._last_failover_mono < 30.0):
            return False
        self._last_failover_mono = now_mono
        self.logger.warning("[Binance] 当前节点异常，尝试切换备用镜像地址...")
        return self.resolve_working_endpoint(prefer_different=True)

    def _fetch_mark_prices(self) -> Dict[str, float]:
        """尽力拉取标记价格 (Mark Price)，失败时不影响主流程。"""
        if not self.base_url or not self._premium_index_supported:
            return {}
        try:
            resp = self.session.get(
                f"{self.base_url}/fapi/v1/premiumIndex",
                timeout=(2.5, 4.0),
            )
            if resp.status_code != 200:
                return {}
            if "application/json" not in resp.headers.get("Content-Type", "").lower():
                self._premium_index_supported = False
                return {}
            payload = resp.json()
            if not isinstance(payload, list):
                return {}

            marks: Dict[str, float] = {}
            for item in payload:
                b_sym = str(item.get("symbol", "")).upper()
                if b_sym in self.active_contracts:
                    try:
                        mp = float(item["markPrice"])
                        if mp > 0:
                            marks[b_sym] = mp
                    except (KeyError, TypeError, ValueError):
                        continue
            return marks
        except Exception as exc:
            self.logger.debug("[Binance] 拉取标记价格失败（已忽略）: %s", exc)
            return {}

    def fetch_prices(self) -> Tuple[Dict[str, BinanceQuote], bool]:
        """拉取所有已发现的美股合约价格，返回 ({yahoo_sym: BinanceQuote}, 是否成功)。"""
        if not self.base_url:
            if not self._try_failover(force=True):
                return {}, False

        for attempt in range(2):
            try:
                resp = self.session.get(
                    f"{self.base_url}/fapi/v2/ticker/price",
                    timeout=self.timeout,
                )
                if resp.status_code in (403, 451) or resp.status_code >= 500:
                    raise requests.HTTPError(f"HTTP {resp.status_code}", response=resp)
                resp.raise_for_status()

                if "application/json" not in resp.headers.get("Content-Type", "").lower():
                    raise ValueError(f"非 JSON 响应: {resp.headers.get('Content-Type', '')}")

                all_tickers = resp.json()
                if not isinstance(all_tickers, list):
                    raise ValueError("ticker/price 返回结构非列表")

                mark_prices = self._fetch_mark_prices()
                quotes: Dict[str, BinanceQuote] = {}
                for item in all_tickers:
                    b_sym = str(item.get("symbol", "")).upper()
                    if b_sym not in self.active_contracts:
                        continue
                    try:
                        last_price = float(item["price"])
                    except (KeyError, TypeError, ValueError):
                        continue
                    if last_price <= 0:
                        continue
                    y_sym = self.active_contracts[b_sym]
                    quotes[y_sym] = BinanceQuote(
                        binance_sym=b_sym,
                        yahoo_sym=y_sym,
                        last_price=last_price,
                        mark_price=mark_prices.get(b_sym),
                    )

                self._consecutive_failures = 0
                return quotes, True

            except Exception as exc:
                self._consecutive_failures += 1
                self.logger.warning(
                    "[Binance] 拉取价格失败 (节点=%s, 连续第 %d 次): %s",
                    self.base_url,
                    self._consecutive_failures,
                    exc,
                )
                if attempt == 0 and (self._consecutive_failures >= 2 or "451" in str(exc) or "403" in str(exc)):
                    if self._try_failover():
                        continue
                break

        return {}, False
