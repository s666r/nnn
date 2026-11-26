"""Yahoo Finance 24H 美股行情客户端（快失败、非阻塞刷新与有限兜底缓存）。"""

from dataclasses import dataclass
from datetime import datetime
import json
import logging
import os
from pathlib import Path
import time
from typing import Dict, List, Optional, Tuple

import requests

from calendar_us import BJ_TZ


@dataclass
class YahooFetchResult:
    prices: Dict[str, dict]
    fresh_count: int
    fallback_count: int
    missing_symbols: List[str]
    request_ok: bool


YAHOO_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (X11; Linux x86_64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/131.0.0.0 Safari/537.36"
    ),
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
    "Accept-Language": "en-US,en;q=0.9",
    "Referer": "https://finance.yahoo.com/",
}


class Yahoo24HClient:
    def __init__(
        self,
        cache_file: Path,
        cache_ttl_seconds: int = 21600,
        stale_fallback_seconds: int = 600,
        proxy: Optional[str] = None,
        timeout: Tuple[float, float] = (4.0, 7.0),
        logger: Optional[logging.Logger] = None,
    ):
        self.cache_file = cache_file
        self.cache_ttl_seconds = cache_ttl_seconds
        self.stale_fallback_seconds = stale_fallback_seconds
        self.timeout = timeout
        self.logger = logger or logging.getLogger("bn_monitor")

        self.session = requests.Session()
        # 显式控制代理，不读取宿主机杂乱环境变量
        self.session.trust_env = False
        if proxy:
            self.session.proxies.update({"http": proxy, "https": proxy})
        self.session.headers.update(YAHOO_HEADERS)

        self.crumb: Optional[str] = None
        self.last_refresh_ts: float = 0.0
        self.hosts = ["query1.finance.yahoo.com", "query2.finance.yahoo.com"]
        self.host_idx = 0

        # {yahoo_sym: {"info": dict, "fetched_mono": float}}
        self.price_cache: Dict[str, dict] = {}
        self._last_refresh_fail_mono: float = 0.0
        self._rate_limited_until: float = 0.0
        self._load_cache()

    def _load_cache(self) -> None:
        if not self.cache_file.is_file():
            return
        try:
            with self.cache_file.open("r", encoding="utf-8") as fh:
                data = json.load(fh)
            ts = float(data.get("ts", 0))
            crumb = data.get("crumb")
            if crumb and (time.time() - ts < self.cache_ttl_seconds):
                self.crumb = crumb
                self.last_refresh_ts = ts
                for k, v in data.get("cookies", {}).items():
                    self.session.cookies.set(k, v)
                self.logger.info("[Yahoo] 已加载本地有效凭证缓存 (Crumb: %s***)", self.crumb[:4])
        except Exception as exc:
            self.logger.warning("[Yahoo] 读取本地凭证缓存失败: %s", exc)

    def _save_cache(self) -> None:
        try:
            self.cache_file.parent.mkdir(parents=True, exist_ok=True)
            tmp_path = self.cache_file.with_suffix(".tmp")
            payload = {
                "ts": self.last_refresh_ts,
                "crumb": self.crumb,
                "cookies": self.session.cookies.get_dict(),
            }
            with tmp_path.open("w", encoding="utf-8") as fh:
                json.dump(payload, fh)
            os.replace(tmp_path, self.cache_file)
        except Exception as exc:
            self.logger.warning("[Yahoo] 保存凭证缓存失败: %s", exc)

    def refresh_credentials(self, force: bool = False) -> bool:
        """获取 Cookie 与 Crumb；失败后进入短暂冷却，避免阻塞主循环。"""
        now_mono = time.monotonic()
        if not force and self._last_refresh_fail_mono > 0 and (now_mono - self._last_refresh_fail_mono < 60.0):
            return False

        for attempt in range(1, 3):
            try:
                self.logger.info("[Yahoo] 自动获取新 Cookie 与 Crumb (第 %d 次)...", attempt)
                self.session.cookies.clear()
                self.session.get("https://fc.yahoo.com", timeout=self.timeout, allow_redirects=True)

                host = self.hosts[self.host_idx]
                resp = self.session.get(f"https://{host}/v1/test/getcrumb", timeout=self.timeout)
                crumb_text = resp.text.strip()

                if resp.status_code == 200 and crumb_text and "<" not in crumb_text:
                    self.crumb = crumb_text
                    self.last_refresh_ts = time.time()
                    self._last_refresh_fail_mono = 0.0
                    self._save_cache()
                    self.logger.info("[Yahoo] 凭证更新成功 (Crumb: %s***)", self.crumb[:4])
                    return True

                self.logger.warning(
                    "[Yahoo] 获取 Crumb 失败 (HTTP %s, host=%s)",
                    resp.status_code,
                    host,
                )
                self.host_idx = (self.host_idx + 1) % len(self.hosts)
            except Exception as exc:
                self.logger.warning("[Yahoo] 获取凭证异常: %s", exc)
                self.host_idx = (self.host_idx + 1) % len(self.hosts)

            if attempt == 1:
                time.sleep(1.0)

        self._last_refresh_fail_mono = time.monotonic()
        return False

    def _fetch_batch(self, batch_symbols: List[str]) -> Tuple[List[dict], bool]:
        """拉取单批报价，返回 (结果列表, 本批请求是否成功到达解析)。"""
        for attempt in range(2):
            host = self.hosts[self.host_idx]
            url = f"https://{host}/v7/finance/quote"
            params = {
                "symbols": ",".join(batch_symbols),
                "crumb": self.crumb,
            }
            try:
                resp = self.session.get(url, params=params, timeout=self.timeout)

                if resp.status_code in (401, 403):
                    self.logger.warning("[Yahoo] 凭证失效 (HTTP %s)，尝试刷新...", resp.status_code)
                    if attempt == 0 and self.refresh_credentials(force=False):
                        continue
                    return [], False

                if resp.status_code == 429:
                    self.logger.warning("[Yahoo] 触发限流 (429, host=%s)，切换节点...", host)
                    self.host_idx = (self.host_idx + 1) % len(self.hosts)
                    if attempt == 0:
                        time.sleep(1.5)
                        continue
                    self._rate_limited_until = time.monotonic() + 30.0
                    return [], False

                resp.raise_for_status()
                payload = resp.json()
                return payload.get("quoteResponse", {}).get("result", []), True

            except ValueError as exc:
                self.logger.warning("[Yahoo] 返回非 JSON 格式 (%s)，尝试刷新凭证...", exc)
                if attempt == 0 and self.refresh_credentials(force=False):
                    continue
                return [], False
            except Exception as exc:
                self.logger.warning("[Yahoo] 批量请求异常 (host=%s): %s", host, exc)
                self.host_idx = (self.host_idx + 1) % len(self.hosts)
                if attempt == 0:
                    time.sleep(0.5)
                    continue
                return [], False

        return [], False

    def fetch_latest_prices(self, symbols: List[str]) -> YahooFetchResult:
        """
        拉取指定美股的最新 24H 价格。
        短时漏抓可回退 stale_fallback_seconds 内的内存缓存；超过时限则剔除，避免陈旧价长期误报。
        """
        if not symbols:
            return YahooFetchResult(prices={}, fresh_count=0, fallback_count=0, missing_symbols=[], request_ok=True)

        now_mono = time.monotonic()
        need_refresh = not self.crumb or (time.time() - self.last_refresh_ts > self.cache_ttl_seconds)

        if need_refresh and not self.refresh_credentials():
            return self._build_fallback_result(symbols, now_mono, fresh_syms=set(), request_ok=False)

        if now_mono < self._rate_limited_until:
            self.logger.info("[Yahoo] 处于 429 冷却期，本轮暂用有效缓存")
            return self._build_fallback_result(symbols, now_mono, fresh_syms=set(), request_ok=False)

        all_results: List[dict] = []
        any_batch_ok = False
        chunk_size = 80
        for idx in range(0, len(symbols), chunk_size):
            if idx > 0:
                time.sleep(0.25)
            batch = symbols[idx : idx + chunk_size]
            batch_items, batch_ok = self._fetch_batch(batch)
            if batch_ok:
                any_batch_ok = True
                all_results.extend(batch_items)
            elif not self.crumb:
                break

        fresh_syms = set()
        now_mono = time.monotonic()
        for item in all_results:
            sym = str(item.get("symbol", "")).upper()
            info = self.extract_latest_24h_price(item)
            if sym and info and info["price"] > 0:
                self.price_cache[sym] = {
                    "info": info,
                    "fetched_mono": now_mono,
                }
                fresh_syms.add(sym)

        return self._build_fallback_result(
            symbols,
            now_mono,
            fresh_syms=fresh_syms,
            request_ok=any_batch_ok and len(fresh_syms) > 0,
        )

    def _build_fallback_result(
        self,
        symbols: List[str],
        now_mono: float,
        fresh_syms: set,
        request_ok: bool,
    ) -> YahooFetchResult:
        prices: Dict[str, dict] = {}
        fallback_count = 0
        missing_symbols: List[str] = []

        for sym in symbols:
            cached = self.price_cache.get(sym)
            if not cached:
                missing_symbols.append(sym)
                continue

            age_mono = now_mono - cached["fetched_mono"]
            if sym in fresh_syms:
                info = dict(cached["info"])
                info["is_cached"] = False
                prices[sym] = info
            elif age_mono <= self.stale_fallback_seconds:
                info = dict(cached["info"])
                info["is_cached"] = True
                prices[sym] = info
                fallback_count += 1
            else:
                missing_symbols.append(sym)

        return YahooFetchResult(
            prices=prices,
            fresh_count=len(fresh_syms),
            fallback_count=fallback_count,
            missing_symbols=missing_symbols,
            request_ok=request_ok,
        )

    @staticmethod
    def extract_latest_24h_price(item: dict) -> Optional[dict]:
        candidates = [
            ("夜盘", item.get("overnightMarketPrice"), item.get("overnightMarketChangePercent"), item.get("overnightMarketTime")),
            ("早盘", item.get("preMarketPrice"), item.get("preMarketChangePercent"), item.get("preMarketTime")),
            ("正盘", item.get("regularMarketPrice"), item.get("regularMarketChangePercent"), item.get("regularMarketTime")),
            ("盘后", item.get("postMarketPrice"), item.get("postMarketChangePercent"), item.get("postMarketTime")),
        ]
        valid = [c for c in candidates if c[1] is not None and c[3] is not None]
        if not valid:
            return None

        valid.sort(key=lambda x: x[3], reverse=True)
        session_name, price, pct, ts = valid[0]
        quote_time_bj = datetime.fromtimestamp(ts, tz=BJ_TZ).strftime("%m-%d %H:%M:%S")
        return {
            "session": session_name,
            "price": float(price),
            "pct": float(pct) if pct is not None else 0.0,
            "quote_time": quote_time_bj,
            "ts": int(ts),
        }
