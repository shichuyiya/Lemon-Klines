# Lemon-Klines

Lemon Light K 线快照数据仓库：GitHub Actions 拉取行情、校验后打包推送到 `kline-snapshot` Release。

## 定时流水线（北京时间）

| 时间 | 工作流 | 内容 |
| --- | --- | --- |
| 11:35 | `minute-intraday.yml` | 重点股/基金 m30 盘中刷新 |
| 15:20、16:20 | `close-daily.yml` | 全市场日线收盘快照，周/月线随日线自动派生；覆盖率门槛 98% |
| close 成功后 | `close-daily.yml` 的 `close_minute` job | 收盘后重点股/基金 m30 |
| 19:00、19:45 | `index-close.yml` | TDX 官网日线包更新后补齐 5 个必备指数 |
| 20:30（周日 10:00） | `maintenance.yml` | 历史回填、全市场 m30 轮转、期货 |
| 22:00 | `snapshot-watchdog.yml` | 快照新鲜度、覆盖率、指数与期货完整性审查 |

日线主源使用腾讯 `newfqkline/get`（三个官方域名自动回退），旧 `fqkline/get` 已被 WAF 拦截。
TDX 官网日线包只有原始价，且约 17:30 后才更新，因此只用于指数原始 OHLC，不用于股票前复权历史。
`close-daily` 在日线覆盖率达到门槛且指数存在时发布；指数由 `index-close` 在同一天稍后补齐。
