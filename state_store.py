"""本地状态持久化与报警降噪状态机模块。"""

import json
import logging
import os
from pathlib import Path
from typing import Any, Dict, Optional


class StateStore:
    def __init__(self, state_file: Path, logger: Optional[logging.Logger] = None):
        self.state_file = state_file
        self.logger = logger or logging.getLogger("bn_monitor")
        self.total_alerts_sent: int = 0
        self.last_heartbeat_epoch: float = 0.0
        self.symbol_states: Dict[str, Dict[str, Any]] = {}
        self.source_outage_alerted: Dict[str, bool] = {
            "binance": False,
            "yahoo": False,
        }
        self._dirty = False
        self.load()

    def load(self) -> None:
        if not self.state_file.is_file():
            return
        try:
            with self.state_file.open("r", encoding="utf-8") as fh:
                data = json.load(fh)
            self.total_alerts_sent = int(data.get("total_alerts_sent", 0))
            self.last_heartbeat_epoch = float(data.get("last_heartbeat_epoch", 0.0))
            raw_syms = data.get("symbol_states", {})
            if isinstance(raw_syms, dict):
                self.symbol_states = raw_syms
            raw_outages = data.get("source_outage_alerted", {})
            if isinstance(raw_outages, dict):
                self.source_outage_alerted["binance"] = bool(raw_outages.get("binance", False))
                self.source_outage_alerted["yahoo"] = bool(raw_outages.get("yahoo", False))
            self.logger.info(
                "[State] 已恢复本地状态: 累计报警=%d, 追踪标的=%d",
                self.total_alerts_sent,
                len(self.symbol_states),
            )
        except Exception as exc:
            self.logger.warning("[State] 读取本地状态文件失败，使用初始状态: %s", exc)

    def save(self, force: bool = False) -> None:
        if not force and not self._dirty:
            return
        try:
            self.state_file.parent.mkdir(parents=True, exist_ok=True)
            tmp_path = self.state_file.with_suffix(".tmp")
            payload = {
                "total_alerts_sent": self.total_alerts_sent,
                "last_heartbeat_epoch": self.last_heartbeat_epoch,
                "symbol_states": self.symbol_states,
                "source_outage_alerted": self.source_outage_alerted,
            }
            with tmp_path.open("w", encoding="utf-8") as fh:
                json.dump(payload, fh, ensure_ascii=False, indent=2)
            os.replace(tmp_path, self.state_file)
            self._dirty = False
        except Exception as exc:
            self.logger.warning("[State] 持久化本地状态失败: %s", exc)

    def evaluate_symbol_alert(
        self,
        yahoo_sym: str,
        diff_pct: float,
        threshold_pct: float,
        now_ts: float,
        cooldown_seconds: int,
        repeat_cooldown_seconds: int,
        step_pct: float,
    ) -> Optional[str]:
        """
        根据报警状态机决定当前标的是否触发报警。
        返回触发原因字符串（如 "首次超限" / "偏离扩大" / "持续超限"），不触发返回 None。
        """
        state = self.symbol_states.get(yahoo_sym)

        if abs(diff_pct) < threshold_pct:
            if state and state.get("breaching"):
                state["breaching"] = False
                state["consecutive_alerts"] = 0
                state["last_alert_diff_pct"] = 0.0
                self._dirty = True
            return None

        if not state:
            return "首次超限"

        last_ts = float(state.get("last_alert_ts", 0.0))
        elapsed = max(0.0, now_ts - last_ts)

        if not state.get("breaching", False):
            # 即使回归后再次越界，也受最小冷却时间保护，防止阈值边缘抖动连发
            if last_ts == 0.0 or elapsed >= cooldown_seconds:
                return "首次超限"
            return None

        if elapsed < cooldown_seconds:
            return None

        last_diff = float(state.get("last_alert_diff_pct", 0.0))
        if (diff_pct * last_diff) < 0:
            return "偏离反转"
        if (abs(diff_pct) - abs(last_diff)) >= step_pct:
            return "偏离扩大"

        consecutive = int(state.get("consecutive_alerts", 1))
        effective_cooldown = cooldown_seconds if consecutive <= 1 else repeat_cooldown_seconds
        if elapsed >= effective_cooldown:
            return "持续超限"

        return None

    def mark_alert_sent(self, yahoo_sym: str, diff_pct: float, sent_ts: float) -> None:
        state = self.symbol_states.get(yahoo_sym, {})
        consecutive = int(state.get("consecutive_alerts", 0)) if state.get("breaching") else 0
        self.symbol_states[yahoo_sym] = {
            "breaching": True,
            "last_alert_ts": sent_ts,
            "last_alert_diff_pct": diff_pct,
            "consecutive_alerts": consecutive + 1,
        }
        self._dirty = True

    def increment_alert_batches(self) -> None:
        self.total_alerts_sent += 1
        self._dirty = True

    def mark_heartbeat_sent(self, epoch_ts: float) -> None:
        self.last_heartbeat_epoch = epoch_ts
        self._dirty = True

    def set_outage_alerted(self, source: str, alerted: bool) -> None:
        if self.source_outage_alerted.get(source) != alerted:
            self.source_outage_alerted[source] = alerted
            self._dirty = True
