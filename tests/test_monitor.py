"""bn_monitor 单元测试套件（覆盖配置、日历、双源客户端、状态机、通知与主控流程）。"""

from datetime import datetime, timezone
import os
from pathlib import Path
import sys
import tempfile
import time
import unittest
from unittest.mock import MagicMock, patch

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from calendar_us import get_global_market_status, get_us_early_close_days, get_us_market_holidays
from clients.binance import BinanceMirrorClient, BinanceQuote, binance_to_yahoo_symbol
from clients.yahoo import Yahoo24HClient
from config import Config
from main import MonitorRunner, SourceHealthTracker, setup_logging
from notifier import EmailNotifier, EmailTask
from state_store import StateStore


class TestConfig(unittest.TestCase):
    def test_placeholder_validation_fails_and_valid_passes(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_dir = Path(tmp)
            env_file = tmp_dir / ".env"
            env_file.write_text(
                "SMTP_USER=your_sender@163.com\n"
                "SMTP_PASS=your_163_auth_code\n"
                "ALERT_TO_EMAILS=alert_receiver@example.com\n"
                "HEARTBEAT_TO_EMAILS=heartbeat_receiver@example.com\n",
                encoding="utf-8",
            )
            keys = ("SMTP_USER", "SMTP_PASS", "ALERT_TO_EMAILS", "HEARTBEAT_TO_EMAILS", "ALERT_TO_EMAIL", "HEARTBEAT_TO_EMAIL")
            saved = {k: os.environ.pop(k, None) for k in keys}
            try:
                cfg = Config.from_env(base_dir=tmp_dir, env_file=env_file)
                errors = cfg.validate()
                self.assertEqual(len(errors), 4)

                env_file.write_text(
                    "SMTP_USER=bot@163.com\n"
                    "SMTP_PASS=secret_code\n"
                    "ALERT_TO_EMAILS=a@qq.com,b@163.com\n"
                    "HEARTBEAT_TO_EMAILS=hb@163.com\n"
                    "BINANCE_TO_YAHOO_OVERRIDES=BBXUSDT:BB,NEWXUSDT:NEW\n",
                    encoding="utf-8",
                )
                for k in keys:
                    os.environ.pop(k, None)
                cfg2 = Config.from_env(base_dir=tmp_dir, env_file=env_file)
                self.assertEqual(cfg2.validate(), [])
                self.assertEqual(cfg2.alert_to_emails, ["a@qq.com", "b@163.com"])
                self.assertEqual(cfg2.binance_to_yahoo_overrides["NEWXUSDT"], "NEW")
                self.assertEqual(cfg2.binance_to_yahoo_overrides["BRKBUSDT"], "BRK-B")
            finally:
                for k, v in saved.items():
                    if v is None:
                        os.environ.pop(k, None)
                    else:
                        os.environ[k] = v


class TestUSCalendar(unittest.TestCase):
    def test_weekend_and_24h_boundary(self) -> None:
        # 2026-11-27 是周五：美东 19:59 (UTC 2026-11-28 00:59) 仍属周五；20:00 (UTC 01:00) 进入周六休市
        fri_1959_utc = datetime(2026, 11, 28, 0, 59, tzinfo=timezone.utc)
        fri_2000_utc = datetime(2026, 11, 28, 1, 0, tzinfo=timezone.utc)
        closed1, status1 = get_global_market_status(fri_1959_utc)
        closed2, status2 = get_global_market_status(fri_2000_utc)
        self.assertFalse(closed1)
        self.assertIn("感恩节次日", status1)
        self.assertTrue(closed2)
        self.assertEqual(status2, "周末休市")

        # 周日 20:00 ET (2026-11-29 20:00 EST = 2026-11-30 01:00 UTC) 恢复正常交易
        sun_2000_utc = datetime(2026, 11, 30, 1, 0, tzinfo=timezone.utc)
        closed3, status3 = get_global_market_status(sun_2000_utc)
        self.assertFalse(closed3)
        self.assertEqual(status3, "正常交易")

    def test_holidays_and_early_closes(self) -> None:
        holidays_2026 = get_us_market_holidays(2026)
        # 2026-07-04 为周六，调休至 2026-07-03 周五休市
        from datetime import date
        self.assertEqual(holidays_2026[date(2026, 7, 3)], "独立日")
        early_2026 = get_us_early_close_days(2026)
        self.assertNotIn(date(2026, 7, 3), early_2026)
        self.assertIn(date(2026, 11, 27), early_2026)
        self.assertIn(date(2026, 12, 24), early_2026)


class TestBinanceClient(unittest.TestCase):
    def test_symbol_mapping_and_discovery_and_failover(self) -> None:
        overrides = {"BBXUSDT": "BB", "BRKBUSDT": "BRK-B"}
        self.assertEqual(binance_to_yahoo_symbol("NVDAUSDT", overrides), "NVDA")
        self.assertEqual(binance_to_yahoo_symbol("BBXUSDT", overrides), "BB")
        self.assertEqual(binance_to_yahoo_symbol("BRKBUSDT", overrides), "BRK-B")

        client = BinanceMirrorClient(
            base_urls=["https://mirror1.test", "https://mirror2.test"],
            overrides=overrides,
            excluded_symbols={"BAD"},
        )

        def make_resp(status=200, ctype="application/json", json_data=None):
            r = MagicMock()
            r.status_code = status
            r.headers = {"Content-Type": ctype}
            r.json.return_value = json_data
            r.raise_for_status = MagicMock()
            return r

        exchange_payload = {
            "symbols": [
                {"symbol": "NVDAUSDT", "contractType": "TRADIFI_PERPETUAL", "underlyingType": "EQUITY", "status": "TRADING"},
                {"symbol": "BBXUSDT", "contractType": "TRADIFI_PERPETUAL", "underlyingType": "EQUITY", "status": "TRADING"},
                {"symbol": "BADUSDT", "contractType": "TRADIFI_PERPETUAL", "underlyingType": "EQUITY", "status": "TRADING"},
                {"symbol": "BTCUSDT", "contractType": "PERPETUAL", "underlyingType": "COIN", "status": "TRADING"},
            ]
        }

        def fake_get(url, timeout=None):
            if url.startswith("https://mirror1.test/fapi/v1/exchangeInfo"):
                return make_resp(status=451, ctype="text/html")
            if url.startswith("https://mirror2.test/fapi/v1/exchangeInfo"):
                return make_resp(status=200, json_data=exchange_payload)
            if url.startswith("https://mirror2.test/fapi/v2/ticker/price"):
                return make_resp(
                    status=200,
                    json_data=[
                        {"symbol": "NVDAUSDT", "price": "150.5"},
                        {"symbol": "BBXUSDT", "price": "4.2"},
                    ],
                )
            if url.startswith("https://mirror2.test/fapi/v1/premiumIndex"):
                return make_resp(
                    status=200,
                    json_data=[{"symbol": "NVDAUSDT", "markPrice": "150.2"}],
                )
            raise AssertionError(f"Unexpected URL: {url}")

        with patch.object(client.session, "get", side_effect=fake_get):
            ok = client.resolve_working_endpoint()
            self.assertTrue(ok)
            self.assertEqual(client.base_url, "https://mirror2.test")
            self.assertEqual(client.active_contracts, {"NVDAUSDT": "NVDA", "BBXUSDT": "BB"})

            quotes, fetch_ok = client.fetch_prices()
            self.assertTrue(fetch_ok)
            self.assertEqual(quotes["NVDA"].last_price, 150.5)
            self.assertEqual(quotes["NVDA"].mark_price, 150.2)
            self.assertIsNone(quotes["BB"].mark_price)


class TestYahooClient(unittest.TestCase):
    def test_extract_latest_and_bounded_fallback(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            client = Yahoo24HClient(
                cache_file=Path(tmp) / "ck.json",
                stale_fallback_seconds=600,
            )
            client.crumb = "test_crumb"
            client.last_refresh_ts = time.time()

            item = {
                "symbol": "NVDA",
                "regularMarketPrice": 100.0,
                "regularMarketTime": 1000,
                "postMarketPrice": 102.0,
                "postMarketTime": 2000,
                "overnightMarketPrice": 105.0,
                "overnightMarketTime": 3000,
            }
            extracted = client.extract_latest_24h_price(item)
            self.assertEqual(extracted["session"], "夜盘")
            self.assertEqual(extracted["price"], 105.0)

            with patch.object(client, "_fetch_batch", return_value=([item], True)):
                res1 = client.fetch_latest_prices(["NVDA", "TSLA"])
                self.assertEqual(res1.fresh_count, 1)
                self.assertEqual(res1.missing_symbols, ["TSLA"])
                self.assertFalse(res1.prices["NVDA"]["is_cached"])

            # 本轮漏抓但在 600s 内，走短时兜底
            with patch.object(client, "_fetch_batch", return_value=([], False)):
                res2 = client.fetch_latest_prices(["NVDA"])
                self.assertEqual(res2.fallback_count, 1)
                self.assertTrue(res2.prices["NVDA"]["is_cached"])

            # 超过 600s 后失效剔除
            client.price_cache["NVDA"]["fetched_mono"] -= 601.0
            with patch.object(client, "_fetch_batch", return_value=([], False)):
                res3 = client.fetch_latest_prices(["NVDA"])
                self.assertEqual(res3.fallback_count, 0)
                self.assertEqual(res3.missing_symbols, ["NVDA"])


class TestStateStoreAndNotifier(unittest.TestCase):
    def test_alert_state_machine_and_persistence(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            state_path = Path(tmp) / "state.json"
            store = StateStore(state_path)

            # 1. 首次越界 -> 立即报警
            r1 = store.evaluate_symbol_alert("NVDA", 11.0, 10.0, 1000.0, 1800, 7200, 5.0)
            self.assertEqual(r1, "首次超限")
            store.mark_alert_sent("NVDA", 11.0, 1000.0)
            store.increment_alert_batches()

            # 2. 冷却期内忽略
            r2 = store.evaluate_symbol_alert("NVDA", 12.0, 10.0, 2000.0, 1800, 7200, 5.0)
            self.assertIsNone(r2)

            # 3. 满最小冷却 1800s，且幅度扩大 >= 5% -> 提前追加
            r3 = store.evaluate_symbol_alert("NVDA", 16.5, 10.0, 2900.0, 1800, 7200, 5.0)
            self.assertEqual(r3, "偏离扩大")
            store.mark_alert_sent("NVDA", 16.5, 2900.0)

            # 4. 第 2 次后进入长冷却 7200s；只过 2000s 且未扩大 -> 不报
            r4 = store.evaluate_symbol_alert("NVDA", 17.0, 10.0, 4900.0, 1800, 7200, 5.0)
            self.assertIsNone(r4)

            # 5. 满 7200s -> 持续超限
            r5 = store.evaluate_symbol_alert("NVDA", 17.0, 10.0, 10200.0, 1800, 7200, 5.0)
            self.assertEqual(r5, "持续超限")

            # 6. 回归正常区间 -> 重置
            r6 = store.evaluate_symbol_alert("NVDA", 2.0, 10.0, 10500.0, 1800, 7200, 5.0)
            self.assertIsNone(r6)
            store.save(force=True)

            # 7. 重新加载保持状态
            reloaded = StateStore(state_path)
            self.assertEqual(reloaded.total_alerts_sent, 1)
            self.assertFalse(reloaded.symbol_states["NVDA"]["breaching"])

    def test_notifier_backoff_and_health_tracker(self) -> None:
        notifier = EmailNotifier("smtp.163.com", 465, "u@163.com", "p")
        task = EmailTask("alert", ["a@qq.com"], "sub", "<p>hi</p>")
        with patch("notifier.smtplib.SMTP_SSL", side_effect=OSError("smtp down")):
            self.assertFalse(notifier.send_sync(task))
            self.assertTrue(notifier.is_in_backoff())
            self.assertFalse(notifier.enqueue(task))

        with tempfile.TemporaryDirectory() as tmp:
            store = StateStore(Path(tmp) / "s.json")
            tracker = SourceHealthTracker(fail_threshold_seconds=180)
            self.assertIsNone(tracker.evaluate("binance", False, 100.0, store))
            self.assertIsNone(tracker.evaluate("binance", False, 200.0, store))
            outage = tracker.evaluate("binance", False, 281.0, store)
            self.assertEqual(outage, (False, 181.0))
            store.set_outage_alerted("binance", True)
            recovery = tracker.evaluate("binance", True, 300.0, store)
            self.assertEqual(recovery, (True, 0.0))


class TestMonitorRunnerIntegration(unittest.TestCase):
    def test_single_step_triggers_alert_and_startup_heartbeat(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_dir = Path(tmp)
            env_file = tmp_dir / ".env"
            env_file.write_text(
                "SMTP_USER=bot@163.com\n"
                "SMTP_PASS=secret\n"
                "ALERT_TO_EMAILS=alert@qq.com\n"
                "HEARTBEAT_TO_EMAILS=hb@qq.com\n",
                encoding="utf-8",
            )
            cfg = Config.from_env(base_dir=tmp_dir, env_file=env_file)
            cfg.ensure_directories()
            cfg.logger = setup_logging(cfg.log_dir, "INFO", 7)
            try:
                binance_client = MagicMock()
                binance_client.base_url = "https://www.cagxfucoftt.com"
                binance_client.active_contracts = {"NVDAUSDT": "NVDA"}
                binance_client.newly_discovered_contracts = {}
                binance_client.fetch_prices.return_value = (
                    {"NVDA": BinanceQuote("NVDAUSDT", "NVDA", last_price=140.0, mark_price=139.0)},
                    True,
                )

                yahoo_client = MagicMock()
                now_ts = time.time()
                from clients.yahoo import YahooFetchResult
                yahoo_client.fetch_latest_prices.return_value = YahooFetchResult(
                    prices={
                        "NVDA": {
                            "session": "正盘",
                            "price": 100.0,
                            "pct": 1.0,
                            "quote_time": "22:00:00",
                            "ts": int(now_ts),
                            "is_cached": False,
                        }
                    },
                    fresh_count=1,
                    fallback_count=0,
                    missing_symbols=[],
                    request_ok=True,
                )

                notifier = MagicMock()
                notifier.send_sync.return_value = True
                store = StateStore(cfg.state_file, cfg.logger)

                runner = MonitorRunner(cfg, binance_client, yahoo_client, notifier, store)
                runner.step(sync_notify=True)

                # 1 封价差报警 + 1 封启动心跳
                self.assertEqual(notifier.send_sync.call_count, 2)
                kinds = [call.args[0].kind for call in notifier.send_sync.call_args_list]
                self.assertEqual(kinds, ["alert", "heartbeat"])
                self.assertEqual(store.total_alerts_sent, 1)
                self.assertTrue(store.symbol_states["NVDA"]["breaching"])
            finally:
                for h in list(cfg.logger.handlers):
                    h.close()
                    cfg.logger.removeHandler(h)


if __name__ == "__main__":
    unittest.main(verbosity=2)
