"""币安美股永续合约 vs Yahoo 24H 美股 价差监控主程序。"""

import argparse
import logging
from logging.handlers import TimedRotatingFileHandler
from pathlib import Path
import signal
import sys
import threading
import time
from typing import Dict, List, Optional, Tuple

from calendar_us import format_uptime, get_global_market_status, now_bj, now_bj_str
from clients import BinanceMirrorClient, Yahoo24HClient
from config import Config, ConfigError
from notifier import (
    EmailNotifier,
    EmailTask,
    build_alert_html,
    build_health_alert_html,
    build_heartbeat_html,
)
from state_store import StateStore


def setup_logging(log_dir: Path, log_level: str, backup_days: int) -> logging.Logger:
    log_dir.mkdir(parents=True, exist_ok=True)
    logger = logging.getLogger("bn_monitor")
    logger.setLevel(getattr(logging, log_level, logging.INFO))
    logger.handlers.clear()
    logger.propagate = False

    formatter = logging.Formatter(
        fmt="[%(asctime)s] [%(levelname)s] %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )

    file_handler = TimedRotatingFileHandler(
        filename=str(log_dir / "bn_monitor.log"),
        when="midnight",
        interval=1,
        backupCount=max(1, backup_days),
        encoding="utf-8",
    )
    file_handler.setFormatter(formatter)

    stream_handler = logging.StreamHandler(sys.stdout)
    stream_handler.setFormatter(formatter)

    logger.addHandler(file_handler)
    logger.addHandler(stream_handler)
    return logger


class SourceHealthTracker:
    """追踪双数据源连续异常时长，触发自告警与恢复通知。"""

    def __init__(self, fail_threshold_seconds: int):
        self.fail_threshold_seconds = fail_threshold_seconds
        self.down_since: Dict[str, Optional[float]] = {
            "binance": None,
            "yahoo": None,
        }

    def evaluate(
        self,
        source: str,
        is_healthy: bool,
        now_mono: float,
        state_store: StateStore,
    ) -> Optional[Tuple[bool, float]]:
        """
        返回 None 表示状态无通知变化；
        返回 (False, down_seconds) 表示触发故障告警；
        返回 (True, 0.0) 表示触发恢复通知。
        """
        if is_healthy:
            self.down_since[source] = None
            if state_store.source_outage_alerted.get(source, False):
                return True, 0.0
            return None

        if self.down_since[source] is None:
            self.down_since[source] = now_mono
            return None

        down_seconds = now_mono - self.down_since[source]
        if (
            not state_store.source_outage_alerted.get(source, False)
            and down_seconds >= self.fail_threshold_seconds
        ):
            return False, down_seconds
        return None


class MonitorRunner:
    def __init__(
        self,
        cfg: Config,
        binance_client: BinanceMirrorClient,
        yahoo_client: Yahoo24HClient,
        notifier: EmailNotifier,
        state_store: StateStore,
    ):
        self.cfg = cfg
        self.logger = cfg.logger
        self.binance_client = binance_client
        self.yahoo_client = yahoo_client
        self.notifier = notifier
        self.state_store = state_store

        self.start_mono = time.monotonic()
        self.last_contract_refresh_mono = 0.0
        self.startup_heartbeat_pending = cfg.send_startup_heartbeat
        self.last_heartbeat_mono = self._init_heartbeat_mono()
        self.health_tracker = SourceHealthTracker(cfg.health_alert_fail_seconds)

        self.last_poll_time = "尚未完成"
        self.last_binance_fetched = 0
        self.last_yahoo_fresh = 0
        self.last_yahoo_fallback = 0
        self.last_missing_yahoo: List[str] = []
        self.last_comparisons: List[dict] = []

    def _init_heartbeat_mono(self) -> float:
        now_mono = time.monotonic()
        if self.state_store.last_heartbeat_epoch <= 0:
            return now_mono
        elapsed_since_last = max(0.0, time.time() - self.state_store.last_heartbeat_epoch)
        # 若重启距上次心跳已超时，则立即让下轮进入心跳；否则延续剩余周期
        return now_mono - min(elapsed_since_last, float(self.cfg.heartbeat_interval_seconds))

    def _dispatch_email(self, task: EmailTask, sync: bool) -> bool:
        if sync:
            return self.notifier.send_sync(task)
        return self.notifier.enqueue(task)

    def _check_source_health(
        self,
        source: str,
        label: str,
        is_healthy: bool,
        detail: str,
        now_mono: float,
        sync_notify: bool,
    ) -> None:
        event = self.health_tracker.evaluate(source, is_healthy, now_mono, self.state_store)
        if event is None:
            return

        is_recovery, down_sec = event
        if is_recovery:
            title = f"[监控恢复] {label}数据源已恢复正常"
            details = [
                f"数据源：{label}",
                f"恢复说明：{detail}",
            ]
        else:
            title = f"[监控异常告警] {label}数据源连续 {int(down_sec)} 秒抓取失败"
            details = [
                f"数据源：{label}",
                f"连续异常时长：{int(down_sec)} 秒（阈值 {self.cfg.health_alert_fail_seconds} 秒）",
                f"故障详情：{detail}",
            ]

        task = EmailTask(
            kind="health",
            to_emails=self.cfg.heartbeat_to_emails,
            subject=title,
            html_body=build_health_alert_html(title, is_recovery, details),
        )
        if self._dispatch_email(task, sync=sync_notify):
            self.state_store.set_outage_alerted(source, not is_recovery)

    def step(self, sync_notify: bool = False) -> None:
        now_mono = time.monotonic()

        # 1. 首次启动或定时刷新币安已上线美股合约列表
        if (
            self.binance_client.base_url is None
            or (now_mono - self.last_contract_refresh_mono) >= self.cfg.contract_refresh_seconds
        ):
            self.binance_client.resolve_working_endpoint()
            self.last_contract_refresh_mono = now_mono

        active_contracts = self.binance_client.active_contracts
        target_yahoo_syms = sorted(set(active_contracts.values()))
        total_contracts = len(target_yahoo_syms)

        is_global_closed, global_status = get_global_market_status()
        global_threshold = (
            self.cfg.off_market_threshold_pct if is_global_closed else self.cfg.normal_threshold_pct
        )

        # 2. 双源拉取行情
        binance_quotes, binance_ok = self.binance_client.fetch_prices()
        yahoo_res = self.yahoo_client.fetch_latest_prices(target_yahoo_syms)

        # 3. 双源健康度检查
        binance_healthy = binance_ok and (total_contracts == 0 or len(binance_quotes) > 0)
        self._check_source_health(
            source="binance",
            label="币安镜像站",
            is_healthy=binance_healthy,
            detail=f"节点={self.binance_client.base_url or '无可用节点'}, 获取={len(binance_quotes)}/{total_contracts}",
            now_mono=now_mono,
            sync_notify=sync_notify,
        )

        yahoo_healthy = total_contracts == 0 or yahoo_res.request_ok or yahoo_res.fresh_count > 0
        self._check_source_health(
            source="yahoo",
            label="Yahoo Finance",
            is_healthy=yahoo_healthy,
            detail=f"实时获取={yahoo_res.fresh_count}/{total_contracts}, 缓存兜底={yahoo_res.fallback_count}",
            now_mono=now_mono,
            sync_notify=sync_notify,
        )

        # 4. 逐只对比并判定报警状态机
        now_ts = time.time()
        comparisons: List[dict] = []
        triggered_to_alert: List[dict] = []

        for y_sym in target_yahoo_syms:
            b_quote = binance_quotes.get(y_sym)
            y_info = yahoo_res.prices.get(y_sym)
            if not b_quote or not y_info:
                continue

            y_price = y_info["price"]
            if y_price <= 0:
                continue

            diff_pct = (b_quote.last_price - y_price) / y_price * 100.0
            mark_diff_pct = (
                (b_quote.mark_price - y_price) / y_price * 100.0
                if b_quote.mark_price is not None
                else None
            )
            quote_age_sec = max(0.0, now_ts - y_info["ts"])

            if is_global_closed:
                threshold_pct = self.cfg.off_market_threshold_pct
                mode_reason = global_status
            elif quote_age_sec > self.cfg.stale_quote_seconds:
                threshold_pct = self.cfg.off_market_threshold_pct
                mode_reason = f"报价超{int(quote_age_sec // 3600)}h未更新(休市/停牌)"
            else:
                threshold_pct = self.cfg.normal_threshold_pct
                mode_reason = global_status

            record = {
                "yahoo_sym": y_sym,
                "binance_sym": b_quote.binance_sym,
                "binance_price": b_quote.last_price,
                "mark_price": b_quote.mark_price,
                "yahoo_price": y_price,
                "diff_pct": diff_pct,
                "mark_diff_pct": mark_diff_pct,
                "threshold_pct": threshold_pct,
                "session": y_info["session"],
                "quote_time": y_info["quote_time"],
                "is_cached": y_info.get("is_cached", False),
                "mode_reason": mode_reason,
            }
            comparisons.append(record)

            trigger_reason = self.state_store.evaluate_symbol_alert(
                yahoo_sym=y_sym,
                diff_pct=diff_pct,
                threshold_pct=threshold_pct,
                now_ts=now_ts,
                cooldown_seconds=self.cfg.alert_cooldown_seconds,
                repeat_cooldown_seconds=self.cfg.alert_repeat_cooldown_seconds,
                step_pct=self.cfg.alert_step_pct,
            )
            if trigger_reason:
                record["trigger_reason"] = trigger_reason
                triggered_to_alert.append(record)

        comparisons.sort(key=lambda x: abs(x["diff_pct"]), reverse=True)
        triggered_to_alert.sort(key=lambda x: abs(x["diff_pct"]), reverse=True)

        self.last_poll_time = now_bj_str()
        self.last_binance_fetched = len(binance_quotes)
        self.last_yahoo_fresh = yahoo_res.fresh_count
        self.last_yahoo_fallback = yahoo_res.fallback_count
        self.last_missing_yahoo = yahoo_res.missing_symbols
        self.last_comparisons = comparisons

        top_preview = ""
        if comparisons:
            top3 = comparisons[:3]
            top_preview = " | Top3: " + ", ".join(
                f"{c['yahoo_sym']}({c['diff_pct']:+.2f}%)" for c in top3
            )
        self.logger.info(
            "[%s ±%.0f%%] 币安:%d/%d Yahoo实时:%d/%d(兜底:%d) 对比:%d/%d%s",
            global_status,
            global_threshold,
            self.last_binance_fetched,
            total_contracts,
            self.last_yahoo_fresh,
            total_contracts,
            self.last_yahoo_fallback,
            len(comparisons),
            total_contracts,
            top_preview,
        )

        # 5. 发送价差报警邮件
        if triggered_to_alert:
            syms_preview = ", ".join(x["yahoo_sym"] for x in triggered_to_alert[:5])
            if len(triggered_to_alert) > 5:
                syms_preview += f" 等{len(triggered_to_alert)}只"
            subject = f"[价差报警-{global_status}] {syms_preview} 偏离超限 ({now_bj().strftime('%H:%M')})"
            body = build_alert_html(triggered_to_alert, global_status)
            task = EmailTask(
                kind="alert",
                to_emails=self.cfg.alert_to_emails,
                subject=subject,
                html_body=body,
            )
            if self._dispatch_email(task, sync=sync_notify):
                sent_ts = time.time()
                for item in triggered_to_alert:
                    self.state_store.mark_alert_sent(item["yahoo_sym"], item["diff_pct"], sent_ts)
                self.state_store.increment_alert_batches()

        # 6. 心跳报告邮件
        need_heartbeat = self.startup_heartbeat_pending or (
            (now_mono - self.last_heartbeat_mono) >= self.cfg.heartbeat_interval_seconds
        )
        if need_heartbeat:
            tag = "启动成功" if self.startup_heartbeat_pending else "每小时心跳"
            hb_subject = (
                f"[{tag}] 币安美股监控 | {global_status}(±{global_threshold:.0f}%) "
                f"| 对比 {len(self.last_comparisons)}/{total_contracts}"
            )
            newly_discovered_snapshot = dict(self.binance_client.newly_discovered_contracts)
            hb_body = build_heartbeat_html(
                uptime_str=format_uptime(now_mono - self.start_mono),
                global_status=global_status,
                global_threshold=global_threshold,
                binance_endpoint=self.binance_client.base_url or "",
                total_contracts=total_contracts,
                binance_fetched=self.last_binance_fetched,
                yahoo_fresh=self.last_yahoo_fresh,
                yahoo_fallback=self.last_yahoo_fallback,
                matched_count=len(self.last_comparisons),
                total_alerts_sent=self.state_store.total_alerts_sent,
                last_poll_time=self.last_poll_time,
                missing_yahoo_syms=self.last_missing_yahoo,
                newly_discovered=newly_discovered_snapshot,
                comparisons=self.last_comparisons,
            )
            hb_task = EmailTask(
                kind="heartbeat",
                to_emails=self.cfg.heartbeat_to_emails,
                subject=hb_subject,
                html_body=hb_body,
            )
            dispatched = self._dispatch_email(hb_task, sync=sync_notify)
            if dispatched:
                self.last_heartbeat_mono = now_mono
                self.state_store.mark_heartbeat_sent(time.time())
                self.binance_client.newly_discovered_contracts.clear()
            elif self.startup_heartbeat_pending:
                self.last_heartbeat_mono = now_mono

            if self.startup_heartbeat_pending:
                self.startup_heartbeat_pending = False

        self.state_store.save()

    def run_forever(self, stop_event: threading.Event) -> None:
        self.logger.info(
            "监控启动成功 | 轮询=%ds | 正常阈值=±%.0f%% | 休市阈值=±%.0f%% | 镜像池=%s",
            self.cfg.poll_interval_seconds,
            self.cfg.normal_threshold_pct,
            self.cfg.off_market_threshold_pct,
            self.cfg.binance_base_urls,
        )
        while not stop_event.is_set():
            loop_start = time.monotonic()
            try:
                self.step(sync_notify=False)
            except Exception as exc:
                self.logger.exception("主循环未预期异常: %s", exc)

            spent = time.monotonic() - loop_start
            sleep_time = max(1.0, self.cfg.poll_interval_seconds - spent)
            stop_event.wait(timeout=sleep_time)


def build_runner(cfg: Config) -> MonitorRunner:
    binance_client = BinanceMirrorClient(
        base_urls=cfg.binance_base_urls,
        overrides=cfg.binance_to_yahoo_overrides,
        excluded_symbols=cfg.excluded_symbols,
        proxy=cfg.binance_proxy,
        logger=cfg.logger,
    )
    yahoo_client = Yahoo24HClient(
        cache_file=cfg.yahoo_cache_file,
        cache_ttl_seconds=cfg.yahoo_cache_ttl_seconds,
        stale_fallback_seconds=cfg.yahoo_price_stale_fallback_seconds,
        proxy=cfg.yahoo_proxy,
        logger=cfg.logger,
    )
    notifier = EmailNotifier(
        smtp_host=cfg.smtp_host,
        smtp_port=cfg.smtp_port,
        smtp_user=cfg.smtp_user,
        smtp_pass=cfg.smtp_pass,
        timeout_seconds=cfg.smtp_timeout_seconds,
        logger=cfg.logger,
    )
    state_store = StateStore(state_file=cfg.state_file, logger=cfg.logger)
    return MonitorRunner(
        cfg=cfg,
        binance_client=binance_client,
        yahoo_client=yahoo_client,
        notifier=notifier,
        state_store=state_store,
    )


def parse_args(argv: Optional[List[str]] = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="币安美股永续合约 vs Yahoo 24H 价差监控")
    parser.add_argument("--env-file", type=Path, default=None, help="指定 .env 配置文件路径")
    parser.add_argument("--check-config", action="store_true", help="仅校验配置文件并退出")
    parser.add_argument("--once", action="store_true", help="只执行一轮抓取与对比并退出")
    return parser.parse_args(argv)


def main(argv: Optional[List[str]] = None) -> int:
    args = parse_args(argv)
    cfg = Config.from_env(env_file=args.env_file)
    errors = cfg.validate()
    if errors:
        for err in errors:
            print(f"[配置错误] {err}", file=sys.stderr)
        return 1

    if args.check_config:
        print(f"配置校验通过 | SMTP={cfg.smtp_user} | 镜像站={cfg.binance_base_urls}")
        return 0

    cfg.ensure_directories()
    cfg.logger = setup_logging(cfg.log_dir, cfg.log_level, cfg.log_backup_days)
    runner = build_runner(cfg)

    if args.once:
        try:
            runner.step(sync_notify=True)
        finally:
            runner.state_store.save(force=True)
        return 0

    stop_event = threading.Event()

    def _handle_signal(signum, _frame) -> None:
        cfg.logger.info("收到退出信号 (%s)，正在保存状态并安全退出...", signum)
        stop_event.set()

    signal.signal(signal.SIGINT, _handle_signal)
    if hasattr(signal, "SIGTERM"):
        signal.signal(signal.SIGTERM, _handle_signal)

    runner.notifier.start()
    try:
        runner.run_forever(stop_event)
    finally:
        runner.state_store.save(force=True)
        runner.notifier.stop(timeout=5.0)
        cfg.logger.info("监控已安全停止。")

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
