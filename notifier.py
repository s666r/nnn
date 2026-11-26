"""163 SMTP 异步邮件发送与 HTML 模板模块（含指数退避防风控）。"""

from dataclasses import dataclass
from email.header import Header
from email.mime.text import MIMEText
import html
import logging
import queue
import smtplib
import threading
import time
from typing import Dict, List, Optional

from calendar_us import now_bj_str


@dataclass
class EmailTask:
    kind: str  # "alert" | "heartbeat" | "health"
    to_emails: List[str]
    subject: str
    html_body: str


class EmailNotifier:
    def __init__(
        self,
        smtp_host: str,
        smtp_port: int,
        smtp_user: str,
        smtp_pass: str,
        timeout_seconds: int = 15,
        logger: Optional[logging.Logger] = None,
    ):
        self.smtp_host = smtp_host
        self.smtp_port = smtp_port
        self.smtp_user = smtp_user
        self.smtp_pass = smtp_pass
        self.timeout_seconds = timeout_seconds
        self.logger = logger or logging.getLogger("bn_monitor")

        self._queue: "queue.Queue[Optional[EmailTask]]" = queue.Queue(maxsize=100)
        self._stop_event = threading.Event()
        self._lock = threading.Lock()
        self._pending_heartbeat = False
        self._consecutive_failures = 0
        self._backoff_until_mono = 0.0
        self._worker: Optional[threading.Thread] = None

    def start(self) -> None:
        if self._worker and self._worker.is_alive():
            return
        self._stop_event.clear()
        self._worker = threading.Thread(
            target=self._worker_loop,
            name="smtp-notifier",
            daemon=True,
        )
        self._worker.start()

    def stop(self, timeout: float = 5.0) -> None:
        self._stop_event.set()
        if not self._worker:
            return
        try:
            self._queue.put_nowait(None)
        except queue.Full:
            pass
        self._worker.join(timeout=timeout)

    def is_in_backoff(self) -> bool:
        with self._lock:
            return time.monotonic() < self._backoff_until_mono

    def enqueue(self, task: EmailTask) -> bool:
        """将邮件任务放入后台队列；若处于 SMTP 退避期或队列满则跳过以保护发信账号。"""
        recipients = [e.strip() for e in task.to_emails if e and e.strip()]
        if not recipients:
            self.logger.warning("[Email] 收件人为空，跳过发送: %s", task.subject)
            return False

        with self._lock:
            now_mono = time.monotonic()
            if now_mono < self._backoff_until_mono:
                remain = int(self._backoff_until_mono - now_mono)
                self.logger.warning(
                    "[Email] SMTP 处于失败退避期（剩余 %ds），跳过入队: %s",
                    remain,
                    task.subject,
                )
                return False
            if task.kind == "heartbeat":
                if self._pending_heartbeat:
                    self.logger.info("[Email] 队列中已有待发心跳邮件，跳过重复入队")
                    return False
                self._pending_heartbeat = True

        clean_task = EmailTask(
            kind=task.kind,
            to_emails=recipients,
            subject=task.subject,
            html_body=task.html_body,
        )
        try:
            self._queue.put_nowait(clean_task)
            return True
        except queue.Full:
            if task.kind == "heartbeat":
                with self._lock:
                    self._pending_heartbeat = False
            self.logger.error("[Email] 发送队列已满，丢弃邮件: %s", task.subject)
            return False

    def send_sync(self, task: EmailTask) -> bool:
        """同步发送一封邮件（供 --once 单轮调试模式使用）。"""
        return self._send_smtp(task)

    def _worker_loop(self) -> None:
        while True:
            try:
                task = self._queue.get(timeout=1.0)
            except queue.Empty:
                if self._stop_event.is_set():
                    break
                continue

            if task is None:
                self._queue.task_done()
                break

            try:
                if not self.is_in_backoff():
                    self._send_smtp(task)
                else:
                    self.logger.warning("[Email] 退避期内跳过出队邮件: %s", task.subject)
            finally:
                if task.kind == "heartbeat":
                    with self._lock:
                        self._pending_heartbeat = False
                self._queue.task_done()

    def _send_smtp(self, task: EmailTask) -> bool:
        recipients = [e.strip() for e in task.to_emails if e and e.strip()]
        if not recipients:
            return False

        msg = MIMEText(task.html_body, "html", "utf-8")
        msg["From"] = self.smtp_user
        msg["To"] = ", ".join(recipients)
        msg["Subject"] = Header(task.subject, "utf-8")

        try:
            with smtplib.SMTP_SSL(
                self.smtp_host,
                self.smtp_port,
                timeout=self.timeout_seconds,
            ) as server:
                server.login(self.smtp_user, self.smtp_pass)
                server.sendmail(self.smtp_user, recipients, msg.as_string())

            with self._lock:
                self._consecutive_failures = 0
                self._backoff_until_mono = 0.0
            self.logger.info("[Email] 发送成功 -> %s | %s", recipients, task.subject)
            return True
        except Exception as exc:
            with self._lock:
                self._consecutive_failures += 1
                backoff = min(900.0, 60.0 * (2 ** (self._consecutive_failures - 1)))
                self._backoff_until_mono = time.monotonic() + backoff
            self.logger.error(
                "[Email] 发送失败 (连续第 %d 次，退避 %ds) -> %s | %s | 错误: %s",
                self._consecutive_failures,
                int(backoff),
                recipients,
                task.subject,
                exc,
            )
            return False


def _fmt_opt_price(val: Optional[float]) -> str:
    return f"{val:.4f}" if val is not None else "-"


def _fmt_opt_pct(val: Optional[float]) -> str:
    return f"{val:+.2f}%" if val is not None else "-"


def build_alert_html(triggered_items: List[dict], global_status: str) -> str:
    rows = []
    for item in triggered_items:
        color = "#d93025" if item["diff_pct"] > 0 else "#188038"
        rows.append(
            f"<tr>"
            f"<td><b>{html.escape(item['yahoo_sym'])}</b> ({html.escape(item['binance_sym'])})</td>"
            f"<td style='text-align:right'>{item['binance_price']:.4f}</td>"
            f"<td style='text-align:right'>{_fmt_opt_price(item.get('mark_price'))}</td>"
            f"<td style='text-align:right'>{item['yahoo_price']:.4f}</td>"
            f"<td style='text-align:right;color:{color};font-weight:bold'>{item['diff_pct']:+.2f}%</td>"
            f"<td style='text-align:right'>{_fmt_opt_pct(item.get('mark_diff_pct'))}</td>"
            f"<td style='text-align:center'>±{item['threshold_pct']:.0f}%</td>"
            f"<td>{html.escape(item['trigger_reason'])}</td>"
            f"<td>[{html.escape(item['session'])}] {html.escape(item['quote_time'])}</td>"
            f"<td>{html.escape(item['mode_reason'])}</td>"
            f"</tr>"
        )

    return f"""
    <html>
    <body style="font-family: Arial, 'Microsoft YaHei', sans-serif; font-size: 14px; color: #222;">
      <h3 style="color:#d93025;">币安美股合约 vs Yahoo 美股 价差超限报警</h3>
      <p>
        <b>触发时间（北京）：</b>{now_bj_str()}<br>
        <b>当前全局状态：</b>{html.escape(global_status)}<br>
        <b>本轮触发数量：</b>{len(triggered_items)} 只
      </p>
      <table border="1" cellspacing="0" cellpadding="6" style="border-collapse:collapse; width:100%; font-size:13px;">
        <thead style="background:#f5f5f5;">
          <tr>
            <th>标的 (币安合约)</th>
            <th>币安最新价</th>
            <th>币安标记价</th>
            <th>美股价格</th>
            <th>最新偏离度</th>
            <th>标记偏离度</th>
            <th>触发阈值</th>
            <th>触发原因</th>
            <th>美股盘段 / 报价时间</th>
            <th>判定模式</th>
          </tr>
        </thead>
        <tbody>
          {''.join(rows)}
        </tbody>
      </table>
      <p style="color:#666; font-size:12px;">
        计算公式：(币安价格 - 美股价格) / 美股价格 × 100%。同时展示币安标记价格以便区分流动性插针与整体脱锚。
      </p>
    </body>
    </html>
    """


def build_heartbeat_html(
    uptime_str: str,
    global_status: str,
    global_threshold: float,
    binance_endpoint: str,
    total_contracts: int,
    binance_fetched: int,
    yahoo_fresh: int,
    yahoo_fallback: int,
    matched_count: int,
    total_alerts_sent: int,
    last_poll_time: str,
    missing_yahoo_syms: List[str],
    newly_discovered: Dict[str, str],
    comparisons: List[dict],
) -> str:
    b_rate = (binance_fetched / total_contracts * 100.0) if total_contracts else 0.0
    y_rate = (yahoo_fresh / total_contracts * 100.0) if total_contracts else 0.0
    m_rate = (matched_count / total_contracts * 100.0) if total_contracts else 0.0

    rows = []
    for item in comparisons:
        abs_diff = abs(item["diff_pct"])
        if abs_diff >= item["threshold_pct"]:
            diff_style = "color:#d93025;font-weight:bold;"
        elif abs_diff >= item["threshold_pct"] * 0.6:
            diff_style = "color:#e37400;font-weight:bold;"
        else:
            diff_style = "color:#222;"

        cache_tag = " (缓存)" if item.get("is_cached") else ""
        rows.append(
            f"<tr>"
            f"<td>{html.escape(item['yahoo_sym'])} ({html.escape(item['binance_sym'])})</td>"
            f"<td style='text-align:right'>{item['binance_price']:.4f}</td>"
            f"<td style='text-align:right'>{_fmt_opt_price(item.get('mark_price'))}</td>"
            f"<td style='text-align:right'>{item['yahoo_price']:.4f}</td>"
            f"<td style='text-align:right;{diff_style}'>{item['diff_pct']:+.2f}%</td>"
            f"<td style='text-align:right'>{_fmt_opt_pct(item.get('mark_diff_pct'))}</td>"
            f"<td style='text-align:center'>±{item['threshold_pct']:.0f}%</td>"
            f"<td>[{html.escape(item['session'])}] {html.escape(item['quote_time'])}{cache_tag}</td>"
            f"</tr>"
        )

    notices = []
    if newly_discovered:
        pairs = ", ".join(f"{b}->{y}" for b, y in sorted(newly_discovered.items()))
        notices.append(f"<p style='color:#1a73e8;'><b>[新发现币安合约]</b> {html.escape(pairs)}</p>")
    if missing_yahoo_syms:
        notices.append(
            f"<p style='color:#e37400;'><b>[Yahoo 暂无有效报价/需确认映射 ({len(missing_yahoo_syms)}只)]</b> "
            f"{html.escape(', '.join(missing_yahoo_syms))}</p>"
        )

    table_html = (
        f"""
        <table border="1" cellspacing="0" cellpadding="5" style="border-collapse:collapse; width:100%; font-size:12px;">
          <thead style="background:#f5f5f5;">
            <tr>
              <th>标的 (币安合约)</th>
              <th>币安最新价</th>
              <th>币安标记价</th>
              <th>美股价格</th>
              <th>最新偏离度 (降序)</th>
              <th>标记偏离度</th>
              <th>当前阈值</th>
              <th>美股盘段 / 报价时间</th>
            </tr>
          </thead>
          <tbody>
            {''.join(rows)}
          </tbody>
        </table>
        """
        if rows
        else "<p style='color:#999;'>暂无最新对比数据。</p>"
    )

    return f"""
    <html>
    <body style="font-family: Arial, 'Microsoft YaHei', sans-serif; font-size: 14px; color: #222;">
      <h3 style="color:#1a73e8;">币安美股监控 - 心跳状态报告</h3>
      <table border="1" cellspacing="0" cellpadding="6" style="border-collapse:collapse; margin-bottom:14px; font-size:13px;">
        <tr><td style="background:#f5f5f5;"><b>报告时间（北京）</b></td><td>{now_bj_str()}</td></tr>
        <tr><td style="background:#f5f5f5;"><b>已连续运行时长</b></td><td>{html.escape(uptime_str)}</td></tr>
        <tr><td style="background:#f5f5f5;"><b>当前监控模式</b></td><td>{html.escape(global_status)}（基础阈值 ±{global_threshold:.0f}%）</td></tr>
        <tr><td style="background:#f5f5f5;"><b>当前币安镜像节点</b></td><td>{html.escape(binance_endpoint or '未连接')}</td></tr>
        <tr><td style="background:#f5f5f5;"><b>自动发现合约总数</b></td><td>{total_contracts} 个</td></tr>
        <tr><td style="background:#f5f5f5;"><b>最近一次抓取时间</b></td><td>{html.escape(last_poll_time)}</td></tr>
        <tr><td style="background:#f5f5f5;"><b>最近一次双源抓取</b></td>
            <td>
              币安：{binance_fetched}/{total_contracts} ({b_rate:.1f}%) &nbsp;|&nbsp;
              Yahoo 实时：{yahoo_fresh}/{total_contracts} ({y_rate:.1f}%) (短时缓存兜底: {yahoo_fallback}) &nbsp;|&nbsp;
              有效对比：{matched_count}/{total_contracts} ({m_rate:.1f}%)
            </td>
        </tr>
        <tr><td style="background:#f5f5f5;"><b>累计已发报警批次数</b></td><td>{total_alerts_sent} 次</td></tr>
      </table>

      {''.join(notices)}
      <h4>最近一次全量数据对比（共 {len(comparisons)} 只，按最新偏离度绝对值降序）</h4>
      {table_html}
    </body>
    </html>
    """


def build_health_alert_html(title: str, is_recovery: bool, details: List[str]) -> str:
    color = "#188038" if is_recovery else "#d93025"
    items_html = "".join(f"<li>{html.escape(line)}</li>" for line in details)
    return f"""
    <html>
    <body style="font-family: Arial, 'Microsoft YaHei', sans-serif; font-size: 14px; color: #222;">
      <h3 style="color:{color};">{html.escape(title)}</h3>
      <p><b>通知时间（北京）：</b>{now_bj_str()}</p>
      <ul>{items_html}</ul>
    </body>
    </html>
    """
