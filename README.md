# 币安美股合约 vs Yahoo 24H 价差监控（Ubuntu 生产版）

基于原单文件测试脚本重构的服务器长期运行版本，特点如下：

- **自动发现合约**：通过币安 `exchangeInfo` 自动识别所有 `TRADIFI_PERPETUAL` + `EQUITY` + `TRADING` 合约，无需手动维护固定股票池；发现新合约会在心跳邮件提醒。
- **双价对比**：拉取币安最新成交价（Last）与标记价格（Mark），避免合约插针误判。
- **直连镜像站 & 自动故障转移**：默认直连镜像站候选池（禁用系统代理环境变量），运行时节点失败自动切换备用域名。
- **Yahoo 快失败 & 有限兜底**：取消超长阻塞重睡；短期漏抓最多沿用 `YAHOO_PRICE_STALE_FALLBACK_SECONDS` 内的缓存，避免陈旧价格长期误报。
- **163 邮箱异步发送 & 防风控退避**：后台线程队列发信，不阻塞 15 秒轮询；连续发信失败按指数退避保护邮箱账号。
- **双源健康自监控 & 报警降噪**：数据源连续断连超阈值自动发故障/恢复邮件；同一标的持续超限冷却时间自动拉长，恢复正常后自动重置，状态持久化到本地 `data/monitor_state.json`。

---

## Ubuntu 服务器部署步骤

### 1. 创建虚拟环境并安装依赖
```bash
cd /opt/bn_monitor
python3 -m venv venv
./venv/bin/pip install -r requirements.txt
```

### 2. 配置 `.env`
```bash
cp .env.example .env
vim .env
```
至少填写以下字段：
- `SMTP_USER`：发件 163 邮箱
- `SMTP_PASS`：163 邮箱授权码（非登录密码）
- `ALERT_TO_EMAILS`：价差报警收件人（支持英文逗号分隔多个）
- `HEARTBEAT_TO_EMAILS`：心跳及系统告警收件人
- `BINANCE_BASE_URLS`：直连镜像站候选列表（多个地址逗号分隔）
- `YAHOO_PROXY`：若服务器所在网络无法直连 Yahoo Finance，可填入独立代理地址；直连留空即可

### 3. 配置校验与单轮试跑
```bash
# 仅校验配置是否正确
./venv/bin/python main.py --check-config

# 执行一轮完整抓取、对比与发信测试后退出
./venv/bin/python main.py --once
```

### 4. 使用 `systemd` 后台常驻运行
修改 `deploy/bn-monitor.service` 中的 `User` 与路径后安装服务：
```bash
sudo cp deploy/bn-monitor.service /etc/systemd/system/bn-monitor.service
sudo systemctl daemon-reload
sudo systemctl enable --now bn-monitor
```

常用运维命令：
```bash
# 查看运行状态
sudo systemctl status bn-monitor

# 实时查看日志
sudo journalctl -u bn-monitor -f

# 重启服务（修改 .env 后执行）
sudo systemctl restart bn-monitor
```
