# Hyperliquid 本地下单工具

一个基于官方 `hyperliquid-python-sdk` 的 Hyperliquid 工具，支持本地终端下单，以及只读网页监控面板。网页面板用于查看状态，不提供命令输入、下单或撤单功能。

日常推荐：

- macOS：双击 `order-terminal.command`，打开后可以直接输入 `BTC buy`、`query`。
- 普通终端：直接使用 `./order BTC buy`。
- Windows：双击 `order-terminal-windows.cmd`。

> 真实下单默认会提交到 Hyperliquid。新命令建议先加 `--dry-run` 预演。

## 飞书历史同步（本地子程序）

`sync_history_to_feishu.py` 使用 `.env` 中的飞书自建应用凭据，把 Hyperliquid 历史增量同步到指定多维表格：

- 交易历史：`tblNp0SCcZkyk5Sf`
- 资金费历史：`tbl3ER99oeYGE2kI`
- 当前仓位：`tblk0aXeGF0TtJ4p`（每次成功获取后清空并重写 `coin`、`szi`、`markPx`）

先预览，再正式同步：

```bash
python3 sync_history_to_feishu.py --dry-run
python3 sync_history_to_feishu.py
# 忽略表内最新时间，保留旧记录并从交易所全量追加
python3 sync_history_to_feishu.py --full-refresh
```

每次启动时先删除两张表中由公式标记为 `唯一值=FALSE` 的记录；资金费表当前通过 API 将公式 FALSE 暴露为空白，程序会自动兼容。随后默认从表内最新 `timestamp_ms` 向前回溯 24 小时并直接追加交易所历史，不再逐条扫描去重，从而容忍时间偏差。程序只写入交易所原始毫秒字段 `timestamp_ms`，日期字段 `time` 由飞书公式生成。两张表分别执行 50,000 条上限保护：若现有记录加本轮新增将超限，会先按 `timestamp_ms` 删除最旧记录；可用 `--max-records` 调整上限。可用 `--overlap-hours 48` 调整回溯窗口。首次同步空表时默认从 `2023-01-01 UTC` 开始，也可通过 `--start 2026-07-01` 指定起点。应用密钥只保存在已被 Git 忽略的 `.env` 中。

交易历史同时写入 `oid`（订单 ID）和 `tid`（成交 ID）。一个订单可能产生多笔部分成交并共享 `oid`，因此需要稳定唯一键时优先使用 `tid`；资金费没有成交 ID，使用 `timestamp_ms + coin` 作为唯一键。

## 快速开始

首次安装：

```bash
python3 -m venv .venv
. .venv/bin/activate
python -m pip install -r requirements.txt
cp .env.example .env
```

编辑 `.env`：

```text
account_address=0x主账户地址
secret_key=0x私钥或agent私钥
```

说明：

- `account_address` 必须是主账户地址，不是 agent 地址。
- `secret_key` 可以是主钱包私钥，也可以是已授权的 API wallet / agent 私钥。
- 不要把真实私钥提交进 Git。

## 常用命令

```bash
# 查询账户持仓和挂单
query
order query
order --query

# 持仓表里的 realPnl / result 按账户最近最多 2,000 笔成交计算：
# 已实现盈亏 - 手续费 + 同期资金费 + 交易所当前持仓浮盈亏

# 查询 BTC 行情、文本 K 线、当前持仓和近期成交
BTC

# 预演，不下单
BTC buy --dry-run

# 默认 10 美元看多
BTC buy

# 指定金额
BTC buy 25

# 指定价格
BTC buy 10 --price 75000

# 市价买入 / 卖出，使用 IOC 和滑点保护
BTC buy 10 --market
BTC sell 10 --market
BTC buy 10 --market --slippage 1%

# 只减仓 / 平仓，不允许反手
BTC sell --reduce-only

# 服务器跟踪止损：先按当前 mid 回撤 2% 挂 stop，并写入 server_batch.json 的 trail 任务
BTC sell 50 --trail 2%
# systemd/simple-hyper-trail-worker.timer 可在服务器上每分钟运行一次 trail_worker.py
# query 会在 Server Batch 里展示 trail 任务，并避免和 Open Orders 重复显示
# 取消 trail 会先撤链上 stop 单，再把 server_batch.json 标记为 cancelled
BTC --cancel trail

# 取消 BTC 所有挂单
BTC --cancel

# 取消高于 / 低于当前价的 BTC 挂单
BTC --cancel up
BTC --cancel down

# 取消高于 / 低于指定价格的 BTC 挂单
BTC --cancel up --price 80000
BTC --cancel down --price 75000

# 取消买单 / 卖单 / 止盈 / 止损
BTC --cancel buy
BTC --cancel sell
BTC --cancel tp
BTC --cancel sl

# 取消距今 1 小时 / 天 / 周以上的 BTC 挂单
BTC --cancel hour
BTC --cancel day
BTC --cancel week

# 取消距今 3-5 小时，或 3 小时以上的 BTC 挂单
BTC --cancel hour --range 3 5
BTC --cancel hour --range 3

# 取消指定订单
BTC --cancel 441260592983
```

## 命令结构

下单命令可以理解成 6 段：

```text
coin side amount entry/exec tp/sl reduce-only
```

示例：

```bash
BTC buy 100 --price 68000 --tp 72000 --sl 65000
```

各段含义：

- `coin`：标的，例如 `BTC`、`ETH`、`xyz:SMSN`，以 Hyperliquid `meta` API 返回的名字为准。
- `side`：方向，支持 `buy/sell`，对称单使用 `both`。
- `amount`：美元名义金额，默认 `10`；也可以用 `--total` 表示总金额。
- `entry/exec`：入场或执行方式，例如 `--market`、`--price`、`--offset`、`--stop`、`--take`、`--level`、`--range`、`--for`、`--while`、`--tif`、`--slippage`。
- `tp/sl`：止盈止损，例如 `--tp 2%+0.1% --sl 2%-0.1%`；百分比不写正负号时会按方向自动判断。
- `--reduce-only`：只减仓，不允许反手。

默认行为：

- 默认网络是主网。
- 默认真实提交下单或撤单；加 `--dry-run` 只预演。
- 加 `--explain` 只打印解析后的订单计划，不提交，也不计算账户指标。
- 不填价格时，限价单默认按同向订单簿第 `10` 档挂单，且默认 `ALO`。
- `--market` 会按当前 mid 计算数量，并用带滑点保护的 IOC 单成交。
- 真实下单前会尝试把当前合约 cross 杠杆设置为 `maxLeverage`；如果标的不支持 cross，会自动切到 isolated，默认 `5x`。对于 grid 中明确为 Isolated 且当前空仓的新开仓，会先设置为该标的 `maxLeverage`。
- 如果数量 round 后名义价值低于 `10` 美元，会向上补一个数量步进。
- 前台只显示核心结果，完整日志写入 `logs/`。

## 对称单

对称单一次提交两个普通限价单：基准价下方挂买单，基准价上方挂卖单，两个方向金额相同。

```bash
# 用当前 mid 做中心：跌 2% 买，涨 2% 卖
BTC both 100 --offset 2%

# 指定 75000 做中心：73500 买，76500 卖
BTC both 100 --price 75000 --offset 2%

# 总金额 200，自动拆成买卖各 100
BTC both --total 200 --offset 2% --explain

# 对称单也可以给两边各自带 TP/SL
JPY both 20 --offset 2% --tp 1% --sl 0.7%
```

注意：

- `amount` 是每边金额；`--total` 会平均拆成买卖两边。
- `--price` 是中心价；不写时使用当前 mid。
- `--offset` 支持百分比或绝对价差，例如 `2%`、`1500`。
- 实际名义金额会按交易所数量精度和当前 mid 的最小价值校验向上取整，可能略高于输入值。
- 对称单只做普通限价单，可以带 `--tp` / `--sl`；买腿按多单方向计算，卖腿按空单方向计算。
- 对称单不能和 `--market`、`--stop`、`--take`、`--for`、`--while`、`--range`、`--scale` 混用。

## 服务器真实网格单

`grid` 使用有限订单链，并以零持仓为长期目标。新 Grid 初始为空。P4 提高减仓订单在 P3 的优先级，必要时在当前 mid 外侧入队一张只减仓限价单。

业务上的 `leg=0` 定义为经济链净成交数量归零（内部按 `1e-12` 的 Decimal 容差判断）；净成交数量非零为 `leg=1`。账本可核验时，Worker 会据此同步订单上的 `grid_leg`，并以账本值判断链是否闭合；账本暂不可核验时不据此终结。升级前已存在的 P0/P4 市价成交及其反向子单继续沿用原经济链；新 P0 反向子单使用独立分支经济链，并承接本次 P0 根市价成交的链盈亏。

每张格子单同时持久化 `iteration`。旧 P0/P4 意图的 near/far 首批 GTC 单都从 `0` 开始；此后每次真实提交 ALO 都加 `1`。若 ALO 因 post-only 被拒并外移后重挂，外移重挂几次就继续累加几次。`grid --query` 的订单明细通过 `iter` 列显示该值；升级前已有单兼容记为 `0`。

### 自动接管持仓

Worker 每轮读取已配置交易账户在原生和 HIP-3 DEX 的永续持仓。发现没有 Grid 的非零持仓时，为该账户和标的创建一条空 Grid，并让它参与本轮 P4 检查。P4、P3 和 P2 统一以零持仓为长期目标，现有经济链照常续单。重复读到同一仓位不会重复创建。

新建和现有 Grid 的基础 Gap 统一按 **2 × 有效 maker 费率** 计算；P2 增仓 replacement 的动态 Gap 见下方 P2 定义。实际生成限价时依据 `sz_decimals` 和交易所价格精度向外取整：买价向下、卖价向上，保证价格取整不会缩小 Gap。现有 Grid 在首次成功取得中间价和费率时重算一次，后续新单、续单及重挂外移使用该 Gap；现有活跃挂单保留原价。自动创建的首档名义目标为 11 USDC（按交易所数量精度向上取整）；P4 仍按实际剩余的可减持仓限制数量。

### 手动添加 P3 经济链

服务器另有独立的一次性命令 `p3_queue_add.py`，用于从终端请求把一组指定价格的限价单加入 P3。命令只追加到 `/var/lib/simple-hyper/manual_p3_inbox.json` 临时收件账本，不直接改写正在由 Worker 维护的 `server_batch.json`，也不会直接向交易所下单或撤单。Worker 在 P8/P9 等正常阶段结束后导入收件项，每轮最多导入 10 个请求；导入后的 P3 单从下一轮开始处理。若 Worker 在主账本落盘后中断，下轮会按请求 ID 对账后确认收件，避免重复入队。每个价格生成一条独立经济链，价格区间包含起点和终点，`Ladder` 是相邻价格的绝对差。新链按最大 P3 seq 开始编号；P3 按 seq 降序处理，因此起始价那一档优先处理。输入价格和 size 必须符合交易所精度，且每档名义金额至少 10 USDC；程序不会悄悄改价或扩量。新币种没有 Grid 时，Worker 会创建使用零目标的默认 Grid；已有 Grid 的参数不改。命令和 Worker 都会检查重复单，Worker 导入时以当前状态和交易所挂单为准。Worker 提交时仍遵循现有资金门槛、ALO 和同侧拥挤外移规则，实际挂单价可能从输入价向外调整。

币种和方向可以直接作为前两个位置参数；参数名大小写不敏感，旧的 `coin=... Direction=...` 写法仍兼容。每次运行前都会逐笔显示拟加入 P3 的方向、价格、数量、名义金额、预计 seq 和重复项标记，然后只需输入一次 `YES` 确认，包括 `--dry-run`；预计 seq 只按当前快照估算，Worker 导入时会按主账本重新分配。reduce-only 属性由 Worker 根据提交时仓位判断。非交互终端会拒绝执行。

在 Ubuntu 服务器上先预演，再去掉 `--dry-run` 执行：

```bash
sudo -u simplehyper /opt/simple-hyper/p3_queue_add.py \
  xyz:ANT Sell Start_Price=115.25 Size=0.14 Ladder=0.05 End_Price=115.75 --dry-run

sudo -u simplehyper /opt/simple-hyper/p3_queue_add.py \
  xyz:ANT Sell Start_Price=115.25 Size=0.14 Ladder=0.05 End_Price=115.75
```

以上参数会请求产生 11 条 `Sell` 经济链。命令返回 `request_id` 后，条目仍处于收件账本等待 Worker 收尾阶段导入；实际 P3 seq 由 Worker 根据届时主账本分配。若明确需要与现存同侧订单完全相同的价位和数量，可额外传 `--allow-duplicates`；默认会拒绝重复项，Worker 导入时也会再次检查。命令不属于定时任务。导入验证失败的请求会保留在收件账本并标记为 `rejected`，可查看 `/var/lib/simple-hyper/manual_p3_inbox.json`；临时 API 错误会保留为 `pending` 并在后续轮次重试。

### Worker 阶段

- P0 `panic`：`panic_ratio = 清算价与中间价距离 ÷ 最近减仓方向活跃挂单与中间价距离`；当比例 `<= 1` 时触发。P0 按当前仓位的减仓方向寻找经济链：先从 P3 中选择 `p3_queue_seq` 最小、且按实际 IOC 滑点保护价计算的订单名义金额严格大于 `10 USDC` 的链，原 size 和经济链不变；不满足最低金额的链跳过。若没有合格的 P3 链，再选择名义金额严格大于 `10 USDC`、距离中间价最远的活跃减仓单，确认撤单后按原 size 转为 reduce-only IOC；两类都没有合格订单时忽略本轮 P0。最低金额拒单（包括 `minTradeNtlRejected`）按确定失败处理，将原链和原 seq 恢复到 P3，避免留下待核对状态。IOC 成交后沿用 P2 replacement 流程，保留经济链；增仓 replacement 的动态 Gap 规则同 P2。
- P1 `terminal`：仅当可用余额 `withdrawable < 1 USDC` 时，每个账户（跨 DEX 合并）每轮最多撤一张非 reduce-only、净成交数量为 0（leg=0）的活跃单，优先选择最早挂出的订单。账本无法确认净成交数量时跳过。撤单前读取候选币种所属 DEX 的实际持仓。交易所确认撤单后保留原数量和经济链，增仓方向分配全局最小 seq，减仓方向及零持仓分配全局最大 seq。只要本轮有 P1 撤单成功，整轮跳过所有币种的 P3 恢复，P4、P7 等后续阶段照常执行。撤单失败不触发跳过，下一轮重新判断。
- P2 `replacement + anomaly recovery`：处理确认成交的 active 格子单，以实际成交价为锚点在反方向提交 ALO。减仓 replacement 使用基础 Gap；当当前仓位价值严格大于 `10 USDC` 且 replacement 会增仓时，Gap 为 `基础 Gap × ln(仓位价值) × max(1, 0.62 × 统一账户杠杆)`。统一账户杠杆按所有 perp DEX 的 `totalNtlPos` 总和除以所有 DEX 去重后的抵押币种现货余额计算，USDC、USDT、USD 按 1:1:1 计；独立定时器每分钟刷新一次共享快照，P2 按当前仓位价值实时计算动态 Gap。快照超过 120 秒或缺失时，杠杆因子按 `1` 继续使用 `基础 Gap × ln(仓位价值)`，不阻塞 replacement，并在审计中标记回退。部分成交还要先看成交前经济链状态：净成交数量非零（leg=1）且余单被交易所取消时，已成交部分不衍生下一腿，未成交部分进入 P6；净成交数量为 0（leg=0）时，按实际成交量衍生新的反向单。每次成交对账后按账本净成交数量同步 `grid_leg`。衍生单提交前按实际成交量和衍生价格预判订单价值；严格 `< 10 USDC` 时，按该币种数量精度向上扩充到可提交的最小 size，使订单价值至少达到 `10 USDC`，然后正常提交；等于 `10 USDC` 时不扩充。提交前仍按当前仓位判断 reduce-only。raw deficit `< -100` 时，P2 还会扫描异常消失的 OID：只依据同 OID 成交记录确认部分成交；未闭合链（净成交数量不为 0）保留并进入 P3，链净成交数量为 0 且按中间价链盈亏 `>= 0` 才终结。该异常恢复不提交订单。
- P3 `debt queue`：所有未能挂出的订单，以及未闭合链或链盈亏为负/未确认的订单，都是必须重试的债务队列项；链是否闭合按经济链净成交数量是否为 0 判断。只有交易所明确返回保证金不足时状态才记为 `margin`，超时、限流、网络或其他提交失败记为 `chain_debt`。交易所明确返回最低成交金额不足（包括 `minTradeNtlRejected`）时，按该币种 `szDecimals` 将 size 增加一个最小单位并立即重提一次，例如 BTC `0.00023 → 0.00024`；若仍被拒，作为独立 `chain_debt` 保留在 P3，后续再次遇到最低金额拒绝时再递增一个单位，不迁入 P6 聚合。每轮 P3 根据当前快照构建队列，按 `p3_queue_seq` 从大到小（后进先出）逐项恢复；保留所有已有队列号，不重编号。同一轮使用固定快照，重新入队项不会在该轮再次处理，进入 P3 时读取 `withdrawable` 并锁定本轮额度：`withdrawable > 1` 可处理 1 笔、`> 2` 可处理 2 笔，依此递增，`> 10` 时封顶 10 笔；等于整数门槛时不进入下一档。旧记录上的 `p9_restore_not_before` 不再参与资格判断。交易所每轮元数据标记 `isDelisted=true` 的品种不进入可恢复候选池，不占扫描位或恢复额度；其原记录、状态、size、经济链和 seq 全部保留，每轮审计 `grid_p3_delisted_skipped`。提交路径也检查该标记，后续新一轮元数据确认可交易后才重新具备候选资格，不写死币种黑名单。P3 成功提交后会从本轮预计余额中扣除该单按当前杠杆估算的保证金。若预计提交后会触发 P7，则先用 P7 同一套“预计保证金 × 相对 mid 偏离率”给新单和现有 active 非 reduce-only 单评分：新单会成为 P7 第一撤单目标时不请求交易所，保留原队列号并继续检查下一项；若另一张现有订单得分更高，则允许提交，让后续 P7 完成从远单到近单的资金重排。P3 要求 raw deficit `<= -10000` 且本轮没有 P1 撤单成功才恢复，成功提交后退出 P3 队列（通常回到 active，若立即成交则交由 P2）；提交前若本单按当前持仓方向被判为 reduce-only、但数量超过当前持仓扣除同方向已有 reduce-only 挂单后的可减仓容量，则改为非 reduce-only，允许按 P3 风险门槛穿过零；若交易所仍明确返回“会增加仓位”，同一笔继续保留即时非 reduce-only fallback；未知失败移到队尾，已知可重试失败保留原队列号。P3 的链盈亏按中间价计算；仅当净成交数量为 0 且链盈亏 `>= 0` 时允许终结。P6 聚合产生的订单以 `chain_debt` 写入，等下一轮进入同一队列；P6 债务保持原累计 size，若向外移价后 value 回落到 `<= 10 USDC`，不扩量并退回 P6 继续累计。标记为零目标减仓的债务保留只减仓属性。
- P4 `zero-target`：预计净敞口只计入当前 mid ±10×该币种 Gap 范围内的同币种活跃限价单；计算可减持仓时，也只扣除该范围内的减仓挂单。当绝对预计净敞口严格大于 10 USDC 且实际仍有同方向仓位时，先将 10×Gap 内最新可用的 P3 减仓债务分配全局最大 seq + 1。若没有可提级订单，只有当前重新计算的 `panic_ratio` 有效且严格小于 10、并且该币种距离上次 P4 出生至少 24 小时，才会按 mid ±10×Gap 出生一张只减仓阶梯单进入 P3；成功入队时持久化出生时间。冷却期间不新建 P4 单；若有 P3 减仓债务，则仍将距 mid 最近且不超过可减仓容量的一单提到队首。出生门槛不满足时也按此方式提级，不会因此新建订单。升级时从现存 P4 出生单的创建时间恢复冷却。P10 保护单不作为候选。P3 在下一轮按降序恢复。
- P5 `debt-restructure`（历史状态字段仍保留 `p7_` 前缀）：仅在 `raw deficit < -100` 且 `withdrawable < 5` 时运行。只处理同一币种 P3 队列中的 BUY/SELL 单，不限制订单阶段 `leg`，但两单必须来自不同经济链且 `abs(size)` 完全相等；每轮每币种最多重排一对。参与重组的两个 P3 seq 各自持久化最后重组时间，24 小时内不能再次参与 P5 重组；其他未冷却 seq 仍可参与候选配对。两链账本需能追溯到所需成交，且都能按当前中间价计算链盈亏，即视为已确认，不要求净成交数量先归零。链盈亏为“净成交数量 × 当前中间价 + 累计成交现金流 − 累计手续费 + 累计债务转移净额”。以 mid 为中心、按两单原跨度对称平移，只改价格，保留 seq、size 和经济链。若两链估值盈亏不同，记录一笔可追溯、零和的债务转移，使两链调整后盈亏相等；每条链的债务转移按有符号金额累计。P5 不筛选、撤销或重挂任何 active 单；没有可重组队列对时，该币种本轮跳过 P5。历史遗留的 active 撤单意图不会继续执行，会保留原记录并写审计事件。
- P6 `partial-debt accumulator`（累计桶字段仍保留 `p8_` 前缀）：只处理本地持久化状态，不请求交易所。余量按 `economic_chain_id` 分开保存，跨链仅在准备下单时临时合单；同方向、同一 Grid 的可提交余量按 `Σ(剩余 size × 原挂单 price) ÷ Σ剩余 size` 求合并价格，合并名义金额严格 `> 10 USDC` 才生成 P3 队列订单。订单带有逐链数量分配清单和 bundle ID，成交、手续费和现金流按各链分配数量比例回写；P2 replacement 继续携带同一分配清单。达到门槛前的余量仍留在各自原链。旧版没有逐链分配信息的聚合桶保持原值并暂停自动恢复，待审计数据能够确定归属后再处理。
- P7 `withdrawable-tail`（历史恢复字段仍保留 `p9_` 前缀）：P0-P6 全部完成后，清除账户余额缓存并重新读取一次 withdrawable；严格 `< 1 USDC` 时，每个账户每轮从全部 Grid、DEX、币种的 active 非 reduce-only 单中最多撤一张。排序分数为 `(订单价格 × size ÷ 当前杠杆) × abs(mid - 订单价格) ÷ mid`，即预估占用保证金乘以相对盘口偏离率；选择最高分，交易所确认撤单后保留原 `grid_leg`，以新的队列 seq 重新进入 P3，恢复不设冷却。新入队项在下一次 P3 阶段按 seq 降序及原有资金/最低金额门槛处理；旧记录中的 `p9_restore_not_before` 不生效。`withdrawable = 1` 不触发。
- P8 `per-side order-value cap`：按账户、币种和方向分别统计活跃的非 reduce-only 挂单名义价值；每边上限为 `max(100 USDC, withdrawable × 100)`。某边超限时，选择离中间价最远的一张非 reduce-only 单；每轮每个币种每边最多撤一张。交易所确认撤单后，根据交易所当前剩余 `sz` 将该单写回 P3；若是 P6 合单，还按同一比例缩小每条链的分配数量，避免把已成交部分再次排队。seq 小于当前队尾，按 P3 降序恢复时排在后面。
- P9 扫描尚在 P3 的队列项，复用本轮 P8 的中间价。买价严格高于中间价或卖价严格低于中间价，且 `leg=0`、账本确认该链净成交数量为 0、计入手续费和债务转移后的链盈亏 `>= 0` 时，该 seq 自然退出。等于中间价、缺少中间价或账本无法确认时继续保留。退出只更新本地队列，审计事件 `grid_p9_p3_chain_natural_exit` 记录原 seq、链 ID、价格和盈亏。P9 同时接管交易所已有的无归属活跃挂单，之后导入手动 P3 收件请求。
- 历史 P10 晋级和 legacy-pause 自动恢复逻辑已取消；历史 P10 订单标记仍用于保护既有订单，避免 P1/P7/P8 撤销它们。原 P7/P8/P9 持久化字段前缀保留以兼容旧记录。
- P10 `isolated margin floor`：P0-P9 完成后，按账户和 DEX 读取逐仓持仓。对非零逐仓仓位，当 `marginUsed < 1 USDC` 且 action-limit 至少剩 1 个请求时，直接尝试增加固定 `1 USDC`，不预先判断 DEX 或现货余额。每币种每轮最多一次。交易所明确拒绝时记录并在本轮跳过；结果不明确时保留调用前的 `rawUsd` 和意图，在后续轮次核对增量，确认前不重发。
- 每轮按 `P0 → P1 → P2 → P3 → P4 → P5 → P6 → P7 → P8 → P9 → P10 → P11` 执行。P0/P1/P2 必须扫描；P3 仅在 raw deficit `< 0` 时执行；P4 更新本地队列；P2 的异常 OID 扫描仅在 raw deficit `< -100` 时执行；P5 只受自己的债务重组条件控制；P6 无余额和 action-limit 门槛，只做本地累计与入队；P7 在重新读取的 withdrawable 严格 `< 1` 时执行；P8 检查每个币种每边的非 reduce-only 挂单名义价值；P10 补足逐仓保证金。
- P11 仅处理有持仓、近 1 小时无成交且有活跃买卖委托的币种。先提级买卖价差内距中间价最近的 P3 订单；没有候选时，在中间价与最高活跃买价、最低活跃卖价之间分别取均价，以对应活跃订单的剩余数量新建两条经济链并加入 P3。价格按报价精度向外取整，无法满足价差或最低金额时跳过。每轮最多处理一个币种，同币种提级冷却 1 小时，新建冷却 24 小时，两者分别计时。成交历史覆盖不足、账本过期或订阅状态异常时跳过。
- P2/P3 的限价单使用 ALO。若价格已经穿盘、ALO 被 post-only 拒绝，或与同侧已有 active 单距离不足，会沿远离盘口方向每次外移 `1 * gap` 后继续尝试；P2 replacement 每次下单最多累计外移 100 次，其他阶段沿用原重试上限。距离检查只看真实 active 单，不把旧 paused 记录当占位。P3 每次只处理当前队列目标，下一项等待后续队列处理。
- 旧 P0/P4 市价意图用 cloid 对账，确保已成交数量及已生成的 near/far 子单得到完整衔接。
- 除 P10 的逐仓保证金补足外，v2 生命周期不再执行订单 top-up、每侧固定数量 16 张的 active 单上限、dense regrid、ROE/risk-density 暂停、普通 pause/recovery 或保活单逻辑；P8 的每侧名义价值上限仍生效。
- Worker 继续输出 Info/Exchange/API 初始化调用的耗时统计，并把完整明细追加到 `logs/trail-api-timing.jsonl`。

### 查询和取消

网页 Grid 面板用于只读查看当前状态。Grid 自动接管非零仓位并由 Worker 管理；不要使用旧网页命令控制台中的 Grid 创建、修改、反转或取消命令。普通买卖仍可通过本地 `order` / `hl_order.py` 终端命令手动执行。

需要查看单个币种的 Grid 详情时，可在本地终端运行：

```bash
BTC grid --query
```

该查询展示 Grid 配置、仓位、活跃订单和该币种 P3 队列；网页面板集中展示所有币种的 P0–P4 只读视图。网页端不接受类似 `BTC --cancel grid` 的控制命令，也不执行下单、撤单或 Grid 管理操作。

### Worker 行为

- 新建 grid 只保存配置和空 `levels`，不向交易所提交初始限价单。没有仓位和存量挂单时，空 Grid 保持为空。
- active 格子成交后由 P2 立即接续；优先使用成交历史中的实际成交价。若交易所已确认该限价单曾经 `resting`，但成交历史因接口条数上限缺失，则其完全成交价就是原挂单价，允许用保存的价格和数量接续；未确认 resting 的穿盘 GTC/IOC 仍必须等待实际 `avgPx`。
- 每次提交前都根据最新仓位和订单方向重新判断增仓/减仓。减仓单使用 reduce-only，增仓单不使用 reduce-only；P2 异常恢复只入队，最终由 P3 按最新仓位和可减容量决定 reduce-only。
- 接续单若未能挂出，会按真实失败原因保留为 `margin` 或 `chain_debt` 等待 P3；经济链仅在净成交数量为 0 且按中间价计算的链盈亏 `>= 0` 时才能终结，未闭合或估值盈亏为负/未确认时保留为 P3 债务。有效 `leg` 由净成交数量计算；账本无法确认时不会把链当成已闭合。
- P1 撤单按账户计配额，跨 DEX 合并；P5 只重排 P3 队列单，按币种计数，每个币种每轮最多一对，不调用交易所撤单接口。P3 本身按债务队列逐项处理，不额外占用 P1/P5 配额。
- 直接修改 Grid/trail 主账本的命令与 Worker 共用 `server_batch.lock`。终端 `p3_queue_add.py` 只使用独立的 `manual_p3_inbox.lock` 写收件账本，因此不需要 Worker 让出主账本，也不会覆盖 Worker 的在途状态；Worker 收尾阶段持主锁导入请求并落盘。
- 旧任务第一次进入 v2 Worker 时自动迁移：active 的 `grid_leg` 初始标记为 0，paused 会留作 legacy pause/leg 1 兼容记录；账本可核验后按经济链净成交数量刷新。P6 恢复阶段已取消；当前部署状态应保持无 legacy pause 待处理项。

### 接续和边界

- worker 每次至少回看最近 24 小时成交记录；如果 `last_fill_check_ms` 更早，会从更早的断点继续查。
- worker 只维护 `server_batch.json` 里记录的 oid；直接在交易所手动下的新单不会被自动接管。终端 `p3_queue_add.py` 生成的链则由 Worker 导入主账本，再按 P3 流程处理。
- OID 从 open orders 消失时，P2 结合同 OID 的最近成交和订单状态判定：确认全部成交走成交续单；确认同 OID 部分成交才处理 P2/P6；只有没有同 OID 成交记录的取消才按整单恢复。仅有 `origSz` 与 `sz` 的差异不作为成交证据，避免把原地缩量改单误判为 partial fill。异常恢复只在 raw deficit `< -100` 时扫描，未闭合链或按中间价估值盈亏为负/未确认的订单进入 P3；链净成交数量为 0 且估值盈亏 `>= 0` 才终结。
- 服务器断电或 worker 重启后，只要 `server_batch.json` 还在，active、margin 和 chain debt 都会从保存状态继续处理。

## 服务器 Trail 单

`--trail` 是由本工具维护的服务器跟踪止损，不是 Hyperliquid 原生 trailing stop。下单时会先提交一张 stop market 触发单，再把任务写入 `server_batch.json`，后续由 `trail_worker.py` 定时检查价格并修改 stop 触发价。

```bash
# 按当前 mid 回撤 2% 做跟踪卖出
BTC sell 50 --trail 2%

# 允许反手开空；如果只想减仓，显式加 reduce-only
BTC sell 50 --trail 2% --reduce-only

# 查看账户时会展示 Server Batch
query
BTC

# 取消当前 BTC 的 trail 任务
BTC --cancel trail
```

运行逻辑：

- `--trail` 不和 `--price` 混用，锚定价始终用下单时的当前 mid。
- `BTC sell 50 --trail 2%` 会先按 `mid * (1 - 2%)` 挂 stop market；价格继续上涨时，worker 会抬高 stop。
- `BTC buy 50 --trail 2%` 会先按 `mid * (1 + 2%)` 挂 stop market；价格继续下跌时，worker 会压低 stop。
- `amount` 在任务创建后固定，后续只改 stop 触发价，不重新计算金额。
- `reduce_only` 默认是 `False`，允许开仓、减仓或反手；要保护已有仓位时请加 `--reduce-only`。
- 如果原 stop 单已经成交或不再 open，worker 会把任务标记为 `done`。
- `done` 记录最多保留 7 天或 500 条，避免历史记录无限膨胀。
- 已确认 `cancelled` 的整条 grid 和 grid level 不再保留在 `server_batch.json`；`pending_cancel`、`filled` 和 paused 状态仍按原逻辑跟踪或裁剪。

服务器定时和负载：

- `systemd/simple-hyper-trail-worker.timer` 默认每分钟触发一次 `trail_worker.py`。
- `trail_worker.py` 是 one-shot：每次处理当前 `active` trail/grid 任务，处理完即退出。
- 如果上一轮运行超过 1 分钟，文件锁会让下一轮直接跳过，避免并发改同一批订单。
- 单轮运行超过 10 分钟时，systemd 会终止本轮；之后的定时轮次会继续正常运行。
- 没有 `active` 任务时，worker 只打印 `trail_worker: no active trail/grid orders`，不会查询价格或订单。
- 定时 Worker 继续维护 trail 和 grid。实际耗时取决于 Hyperliquid API 网络等待。

### P2 实时监听

`p2_stream_worker.py` 订阅 `userFills` 和 `orderUpdates`，将事件写入运行目录的
`p2-events.sqlite3`。默认三个线程并发预查订单状态。交易状态写入和 replacement
提交共用 `server_batch.lock`，同一时刻仅一个写入者。定时 Worker 持锁期间会在安全检查点
处理待办事件，避免覆盖账本。部分成交的活跃订单继续等待终态。

交易所可能将 reduce-only 订单标记为 `filled`，但实际成交量小于 `origSz`。
当交易所确认 `reduceOnly=true`、剩余量 `sz=0`，且同一订单的成交按 `tid` 去重后，
各笔 `startPosition` 和成交量能连续推算到零仓位、末笔成交时间与订单终态时间一致时，
P2 按实际成交量、加权均价和实际手续费入账，沿用原经济链生成 replacement。
原单未执行的差额不作为残单入队。链的 leg 仍按链净成交量计算，后续下单沿用原有最低金额规则。
仍在等待确认的历史订单重试时也使用这套判断。只有 `unknownOid` 且没有可核对的终态事件时，继续等待。

独立的 `simple-hyper-p2-leverage.timer` 每分钟第 15 秒刷新统一账户杠杆快照。
P2 使用当前仓位价值和快照杠杆计算每笔动态 Gap，不为每笔订单重新抓取全部 DEX。
快照超过 120 秒时使用杠杆因子 1，并记录审计。

成交量完整核对并写入经济台账后才提交 replacement。提交结果不明确时保留客户端订单号，
先向交易所核对。无法确认时保留待处理状态。监听健康且账户匹配时，定时 Worker 每五分钟
执行一次完整 P2 补查。监听断开或健康信息过期时恢复每分钟补查。

安装服务文件后可手动启用监听。原有定时器继续运行。

```bash
sudo install -o root -g root -m 0644 systemd/simple-hyper-p2-stream.service systemd/simple-hyper-p2-leverage.service systemd/simple-hyper-p2-leverage.timer /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl start simple-hyper-p2-leverage.service
sudo systemctl enable --now simple-hyper-p2-leverage.timer simple-hyper-p2-stream.service
sudo journalctl -u simple-hyper-p2-stream.service -n 50 --no-pager
```

停止该服务后，定时 Worker 会恢复完整 P2 扫描。

查询和取消：

- `query` / `BTC` 会读取 `server_batch.json`，在 `Server Batch` 表里展示 trail 状态。
- 属于 active/error trail 的 oid 会从 `Open Orders` 表中过滤掉，避免重复显示。
- `BTC --cancel trail` 会匹配 `active` 和 `error` 状态的 trail 任务，先撤链上订单，再把 batch 标为 `cancelled`。
- 普通 `BTC --cancel` 如果撤到了 batch 里的 oid，也会同步把对应任务标为 `cancelled`。

状态含义：

- `active`：worker 会继续跟踪。
- `done`：链上订单已不再 open，通常是已成交或被外部撤掉。
- `cancelled`：由本工具撤单并停止跟踪。
- `error`：非临时错误，需要人工查看 `error` 字段后处理。

临时限流和错误：

- Hyperliquid / CloudFront 返回 `429/502/503/504` 时，worker 不会把任务停成 `error`。
- 这类错误会保留任务 `active`，写入 `last_error`，并在下一轮继续重试。
- 限流日志追加到 `logs/trail-rate-limit.jsonl`，每行一个 JSON，后续可按 `status_code`、`oid`、`coin` 统计频次。
- 非临时错误才会把任务标成 `error`；旧版 grid 的历史 post-only 拒绝仍属于可恢复情况，不会停掉任务。

## 触发单和止盈止损

`--stop` / `--take` 是入场触发价：

- `--stop` 偏突破入场。
- `--take` 偏触价入场。
- 不写偏移时是触发市价单。
- 写成 `70000+50`、`70000-50`、`70000+0.2%` 时会变成触发限价单。
- 百分比按触发价计算，所以 `70000+2% = 71400`；如果想要 `70140`，写 `70000+0.2%`。

示例：

```bash
# 突破后开仓
BTC sell 25 --stop 70000
BTC buy 25 --stop 80000

# 突破后开仓，并指定触发限价
BTC sell 25 --stop 70000+50
BTC buy 25 --stop 80000+100

# 触价后开仓
BTC buy 25 --take 70000
BTC sell 25 --take 80000

# 触价后开仓，并指定触发限价
BTC buy 25 --take 70000+50
BTC sell 25 --take 80000+100
```

`--tp` / `--sl` 支持绝对价、相对百分比和限价偏移：

```bash
# 保护已有多仓：到价后卖出平仓
BTC sell 25 --tp 72000 --reduce-only
BTC sell 25 --sl 65000 --reduce-only

# 按持仓均价计算相对止盈止损
BTC sell --tp 2%+0.1% --sl 2%-0.1% --reduce-only

# 开仓同时挂止盈止损
BTC buy 100 --price 68000 --tp 72000 --sl 65000

# 触发入场，并只处理 60% 的止盈数量
BTC buy 30 --stop 80000-10 --tp 0.6%+0d0.6
```

百分比不写正负号时，程序按方向自动判断：

- `buy/long`：`--tp 2%` 表示上涨 2% 止盈，`--sl 2%` 表示下跌 2% 止损。
- `sell/short`：`--tp 2%` 表示下跌 2% 止盈，`--sl 2%` 表示上涨 2% 止损。
- 仍然可以显式写 `+2%` 或 `-2%`，显式符号优先。

数量比例后缀：

- 在 `--tp` / `--sl` 后面加 `d0.6` 或 `d60%`，表示按比例处理这笔单子。
- 当前允许范围是 `0 < ratio <= 2`，可以用于部分止盈，也可以用于不对称卖出。

组合规则：

- `--tp` / `--sl` 不加 `--reduce-only` 时，会用 `normalTpsl` 一次提交开仓单和子止盈 / 止损单。
- `--tp` / `--sl` 加 `--reduce-only` 时，会按 `positionTpsl` 提交保护已有仓位的触发单。
- `--stop` / `--take` 可以和 `--tp` / `--sl` 组合成 entry-trigger bracket。

## 分批和梯子单

`--scale` 会把总金额平均拆成多张限价单：

```bash
BTC buy 100 --scale 5 --from 67000 --to 63000
BTC sell 200 --scale 4 --from 72000 --to 76000 --reduce-only
```

梯子单把每一档当成独立订单，使用显式参数：

```bash
# 从 67000 开始，每档差 1000，一共 5 档
BTC buy --for 5 -1000 --price 67000

# 从 80000 一路挂到 85000，每档差 1000
BTC sell --while 85000 +1000 --price 80000

# 普通梯子 + 每档自己的 TP/SL
BTC buy --for 5 -1000 --price 67000 --tp 5%+0 --sl 2%-10

# 触发梯子，只做减仓
BTC sell 10 --while 80000 +1000 --stop 77000 --reduce-only

# 更小步长示例
HYPE buy 13 --for 10 -0.2 --tp 0.05%+0.01%d0.9
HYPE buy 12 --while 65 -0.05 --tp 0.07%+0.01d0.9

# 总金额 120，自动均分到 10 档
HYPE buy --total 120 --for 10 -0.05 --tp 0.07%+0.01d0.9

# 到 68 为止一共 3 档，步长自动计算
HYPE buy --total 50 --while 68 --for 3 --tp 0.07%+0.02d0.9

# 明确起点、终点、步长
HYPE buy 12 --range 66 65 -0.05 --tp 0.07%+0.01d0.9

# 明确起点、终点、档数，步长自动计算
HYPE buy --total 50 --range 68.5 68 --for 3 --tp 0.07%+0.02d0.9

# 只解释解析结果，不提交
HYPE buy --total 120 --range 66 65 -0.05 --tp 0.07%+0.01d0.9 --explain
```

注意：

- `--scale` 每张子单金额必须至少 `10` 美元。
- `--for COUNT STEP` 表示从当前基准价格开始，按 `STEP` 间隔下 `COUNT` 档。
- `--while END STEP` 表示从当前基准价格开始，按 `STEP` 间隔下到 `END` 为止。
- `--while END --for COUNT` 表示从当前基准价格开始，到 `END` 为止一共 `COUNT` 档，程序自动计算步长。
- `--range START END STEP` 表示从 `START` 开始，按 `STEP` 间隔下到 `END` 为止，等价于 `--price START --while END STEP`。
- `--range START END --for COUNT` 表示从 `START` 到 `END` 一共 `COUNT` 档，程序自动计算步长。
- `--total TOTAL` 在梯子单或对称单里表示总金额，会按实际档数均分；不写 `--total` 时，位置参数 `amount` 是每一档金额。
- `STEP` 必须带方向符号，例如 `-0.2`、`+1000`、`-0.5%`。
- 普通梯子可以再配 `--tp` / `--sl`，每一档都会带自己的 bracket。
- 触发梯子可以再配 `--stop` / `--take`，但不能再把 `--tp` / `--sl` 放进同一条命令。

## 标的

官方可交易标的以 Hyperliquid `meta` API 返回的名字为准，不以 App URL 为准。比如 App 路由能打开 `xyz:SAMSUNG`，但 API 真实标的是 `xyz:SMSN`。
本工具不再维护本地标的别名，也不会把 `BTCUSD`、`BTC-PERP`、`SAMSUNG` 这类输入自动改写成其他 API 标的；下单时请直接输入真实标的名。

查询官方标的：

```bash
markets BTC
markets GOLD
markets --dex xyz --limit 10
./hl_markets.py --csv > perp_markets.csv
```

## macOS 和 Windows

macOS 专用终端：

```text
order-terminal.command
```

普通终端：

```bash
./order BTC buy --dry-run
```

Windows 首次安装：

```text
setup-windows.cmd
```

Windows 日常使用：

```text
order-terminal-windows.cmd
```

或者在 CMD / PowerShell 里运行：

```bat
order.cmd BTC buy --dry-run
query.cmd
markets.cmd QQQ
```

## 手机网页控制台

`simple_hyper_server.py` 提供上下布局的只读网页面板：P0 当前持仓与 panic_ratio；P1 Withdrawable 与 raw deficit；P2 按币种分组、价格降序显示活跃委托，并在每个币种总览行展示方向、持仓价值、基础减仓价差和动态加仓价差；P3 队列及按当前中间价估算的链盈亏、净成交数量、累计成交现金流、手续费和债务转移净额；P4 仓位和中间价 ±10×Gap 范围内的活跃增仓/减仓委托及合计差值，并展示最近 10 笔 P4 新建并进入 P3 的减仓单；P5 展示最近 100 对队列重排结果，包括两侧订单的 leg、seq、价格变化、数量、经济链和债务转移。链盈亏按“净成交数量 × 当前中间价 + 累计成交现金流 − 累计手续费 + 累计债务转移净额”计算。历史视图显示最近 24 小时记录并按币种分组。做多/买单统一绿色，做空/卖单统一红色。P3 来源按当前阶段号展示，旧阶段来源标记为历史。主页和旧 `/grid` 地址都打开同一只读面板；网页端没有命令输入、下单、撤单或 Grid 管理入口。

本地或服务器启动：

```bash
cp simple-hyper.env.example simple-hyper.env
set -a
. ./simple-hyper.env
set +a
python3 simple_hyper_server.py --host 0.0.0.0 --port 8787
```

网页查询等待的默认超时是 `300` 秒，可通过 `SIMPLE_HYPER_COMMAND_TIMEOUT` 调整。HTTP 连接读取默认超时为 `15` 秒；同时最多接受 `32` 个连接、运行 `2` 个只读查询子进程，可分别通过 `SIMPLE_HYPER_CONNECTION_READ_TIMEOUT`、`SIMPLE_HYPER_MAX_CONNECTIONS` 和 `SIMPLE_HYPER_MAX_CONCURRENT_COMMANDS` 调整。查询容量已满时 API 快速返回 HTTP `503`。

访问：

```text
http://服务器地址:8787
```

如果设置了 `SIMPLE_HYPER_TLS_CERT` 和 `SIMPLE_HYPER_TLS_KEY`，则使用：

```text
https://服务器地址:8787
```

安全设计：

- 服务器本地 `.env` 或环境变量保存 `account_address` 和 `secret_key`；网页不显示、不接收、不保存密钥。
- 浏览器只访问只读视图，后端提供 P0–P5、最近 24 小时历史和 P3 队列数据；网页不提供下单、撤单、改单或 Grid 管理操作。
- 服务日志不记录请求 body，`hl_order.py` 日志也不会写入密钥。

systemd 常驻可参考：

- `systemd/simple-hyper-sync.service`
- `systemd/simple-hyper-sync.timer`
- `systemd/simple-hyper.service`
- `scripts/simple-hyper-sync.sh`

服务器权限建议：`/opt/simple-hyper` 及其父目录必须由 `root` 所有且不可由 `simplehyper` 写；仅将 `/var/lib/simple-hyper` 运行时状态目录交给 `simplehyper` 写。首次部署先创建服务用户，并安装环境文件、root 执行副本和 units：

```bash
sudo useradd --system --home /var/lib/simple-hyper --shell /usr/sbin/nologin simplehyper
sudo install -o root -g root -m 0755 scripts/simple-hyper-sync.sh /usr/local/sbin/simple-hyper-sync.sh
sudo install -o root -g simplehyper -m 0640 simple-hyper.env /opt/simple-hyper/simple-hyper.env
sudo install -o root -g root -m 0644 systemd/*.service systemd/*.timer /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable --now simple-hyper.service simple-hyper-trail-worker.timer simple-hyper-sync.timer
```

同步脚本的 root 副本属于部署边界；仓库中的同步脚本有更新时，应重新执行对应的 `install` 命令。同步会迁移旧的 `server_batch.json`、`server_batch.lock`、`command_history.json` 和 `logs/`，并在服务成功重启后才记录新 ETag。`simple-hyper.env` 和 `.env` 会在 rsync 更新时保留。

常用命令：

```bash
sudo systemctl restart simple-hyper.service
systemctl status simple-hyper-sync.timer
journalctl -u simple-hyper-sync.service -n 80 --no-pager
```

### Telegram read-only bot

The optional `simple-hyper-telegram.service` returns console modules through Telegram commands. Add `TELEGRAM_BOT_TOKEN` and `TELEGRAM_ALLOWED_CHAT_IDS` to `/opt/simple-hyper/simple-hyper.env`. Start the service once, send `/id` to the bot, add the returned numeric chat ID to the allowlist, then restart the service. Multiple IDs can be comma-separated. The bot only calls the local read-only console API.

Available commands are `/p0`, `/p0history`, `/p1`, `/p2`, `/p3`, `/p4`, `/p4births`, `/p5`, and `/pnl`. `/help` lists them.

```bash
sudo systemctl enable --now simple-hyper-telegram.service
sudo systemctl restart simple-hyper-telegram.service
journalctl -u simple-hyper-telegram.service -n 50 --no-pager
```

## 输出和日志

前台输出只显示账户指标和订单核心字段。数字统一使用千分位并保留 2 位小数。

```text
+- Account ----------------+
| withdrawable(USDC): 0   |
| 统一账户比率: 0.19%        |
| 统一账户杠杆: 0.09x        |
| legacy_pause: 0         |
+----------------------------+
+- Order ------------------+
| coin: xyz:XYZ100           |
| side: B                    |
| midPx: 29,812.00 (725.55)  |
| limitPx: 29,889.00         |
| amount: 10.46              |
+----------------------------+
```

字段说明：

- `side=B`：买入 / 看多。
- `side=A`：卖出 / 看空。
- `midPx`：当前中间价；如果别名有 `rate`，括号里显示换算价。
- `limitPx`：交易所返回的挂单价格。
- `amount`：按挂单价格和数量计算出的实际名义金额。

完整日志保存在：

```text
logs/
```

服务器 trail 限流日志：

```text
logs/trail-rate-limit.jsonl
```

排错时可以加：

```bash
BTC buy --dry-run --verbose
```

如果出现 `Unknown perp coin`，优先用 `markets` 查真实 API 标的，然后在下单命令里直接使用真实标的。

## 项目结构

```text
hl_order.py              # 下单 / 查询主入口
hl_markets.py            # 标的查询入口
trail_worker.py          # server_batch.json 的 trail 任务维护器
simple_hyper/            # 可复用 Python 业务代码
simple_hyper_server.py   # 手机网页控制台
server_batch.json        # 本地/服务器运行时 batch 状态，不提交 Git
manual_p3_inbox.json     # 终端手动 P3 请求收件账本，不提交 Git
command_history.json     # 旧命令控制台兼容数据，不提交 Git
scripts/                 # 运维脚本
systemd/                 # systemd 单元
requirements.txt         # Python 依赖
```

设计约定：

- `hl_order.py` / `hl_markets.py` 保留为命令入口，现有 `order`、`query`、`.cmd` 和网页服务调用方式不变。
- `simple_hyper/` 放可导入业务代码：运行环境、控制台格式化、K 线渲染、订单解析、价格和数量计算。
- `scripts/` 只放 shell/systemd 这类运维脚本。
- 下单路径复用 `Exchange` 内部已经初始化好的 `Info`，减少重复初始化和重复拉取元数据；`query` 路径不创建交易客户端。

## 环境和依赖

`.venv/` 是当前目录专用 Python 虚拟环境，由首次安装命令创建。公开仓库不提交 `.venv/` 和本地 SDK 源码目录，依赖统一由 `requirements.txt` 安装。

当前 SDK 信息：

- SDK：`0.23.0`
- commit：`7ee976d123b1e04295e4a1e37a424ca6a13bef88`
- 官方仓库：https://github.com/hyperliquid-dex/hyperliquid-python-sdk
- 官方 API 文档：https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api

核心依赖：

```text
hyperliquid-python-sdk
eth_account
requests
websocket-client
msgpack
```

如果依赖损坏，可以删掉 `.venv/` 后重新执行首次安装命令。

## 技术备注

价格和数量规则：

- 价格最多 `5` 个有效数字。
- 永续价格小数位最多 `6 - szDecimals`。
- 现货价格小数位最多 `8 - szDecimals`。
- 数量精度由该资产的 `szDecimals` 控制。
- Hyperliquid 同一合约是净仓位逻辑，不会同时存在一条多仓和一条空仓。

`reduce_only` 规则：

```text
reduce_only=False：允许开仓、加仓、减仓、反手
reduce_only=True：只允许减仓 / 平仓，不允许反手
```

统一账户指标口径：

- `withdrawable(USDC)`：`balances[USDC].total - balances[USDC].hold`，与 Worker 的可提余额保护使用同一口径。
- 统一账户比率：将各 DEX 的 maintenance margin 按 collateral token 聚合，再除以对应 spot 抵押品余额，取风险最高的一组。
- 统一账户杠杆：当前总名义仓位 / 活跃抵押品余额。

SDK 用法：

```python
import eth_account
from hyperliquid.exchange import Exchange
from hyperliquid.info import Info
from hyperliquid.utils import constants

info = Info(constants.MAINNET_API_URL, skip_ws=True)
print(info.all_mids()["BTC"])

wallet = eth_account.Account.from_key("0x你的私钥")
exchange = Exchange(wallet, constants.MAINNET_API_URL, account_address="0x主账户地址")
```

## Grid 经济账本（服务器子程序）

### Worker 性能与日志维护

历史成交状态修复使用显式清单命令 `reconcile_historical_fills.py --manifest <已核验清单>
--state-dir /var/lib/simple-hyper`，默认只回放检查；`--apply` 才写入状态。
命令逐 OID 比对清单、交易所成交、只读账本和当前挂单，整批验证后才写入。
已核对的历史成交保留原记录及 hash/tid，标记为 filled 且禁止自动补单，
不会被正常历史裁剪删除；未闭合链保存在独立的 `historical_chain_residuals`
待核对清单中，不进入可提交的 P3 队列。该命令不写账本，不构造交易客户端。
备份和证据回执保存在状态目录的 `reconciliations/<manifest-sha256>/`。

测试统一使用 `.venv/bin/python scripts/run_tests_isolated.py`。启动器会为测试子进程
显式设置一次性的 `SIMPLE_HYPER_STATE_DIR`，避免 Linux/root 环境自动选中生产
`/var/lib/simple-hyper`。仅切换工作目录不能隔离运行状态；服务器测试前后应核对
生产状态文件哈希，并先保存真实状态快照。

Grid 会将 `IncompleteRead`、`ChunkedEncodingError` 和响应提前结束识别为暂时性
网络错误，历史 `error` 行也可进入原有订单/成交对账流程恢复；取消状态不自动恢复。
保留成交数量的 leg-0 补单，在非 reduce-only 且最终价格对应金额低于最低金额时，
保留原数量、经济链和 P3 队列位置，在本地延后，不调用交易所、不占恢复动作额度。
价格、数量或减仓条件改变后会重新检查；已有匹配挂单优先接管，leg-1 的 P6 行为不变。

Worker 每轮为同 network/timeout 的全部活跃 DEX 共用一组 SDK 客户端，
避免重复加载 spot/perp 元数据和账户角色；缓存不跨轮保留，既有阶段边界的
仓位、保证金、成交与盘口刷新继续执行。不同 timeout、network 和只读/交易客户端分开。

`simple-hyper-log-maintenance.timer` 每五分钟检查三份 `trail-*.jsonl` 专用日志。
单文件达到 32 MiB 时轮转并 gzip 压缩，压缩归档保留 30 天；不清理 SQLite 账本。
维护先非阻塞获取 worker batch 锁和账本锁，忙时延后；先摄入所有完整审计记录，
再切换文件代次。账本将代次映射到不重叠的逻辑 offset，避免新文件从字节 0
开始与历史 action 主键冲突；未完成的末行留待下轮，轮转中断可从旧 inode 续读。
压缩在释放 worker 锁后运行。不得用通用 copytruncate/logrotate 另行轮转审计日志。
轮转后 `--rebuild-audit` 会拒绝只用当前文件重建，须先还原完整审计历史。

安装 `systemd/simple-hyper-log-maintenance.{service,timer}` 后执行
`systemctl daemon-reload` 和 `systemctl enable --now simple-hyper-log-maintenance.timer`。
用 `systemctl start simple-hyper-log-maintenance.service` 可立即检查一次；
维护进程与账本 CLI 通过 `grid-economic-ledger.sqlite3.lock` 协调。

`grid_economic_ledger.py` 是只读观察进程：它读取 worker 的 action audit、
`server_batch.json` 和 Hyperliquid 公共历史接口，不加载私钥，也没有下单、改单或撤单能力。

账本用 `economic_chain_id` 串起一次市价成交、对应反向子单及后续替换单。
新生成的根链号统一为 `C + 北京时间 YYMMDDHHmm + 4 位随机大小写字母`，仅在同一
worker 运行内防止重复；已有旧链号保持不变，避免历史账本断链。
P0/P4 的 `economic_chain_id` 与交易所 `cloid` 分开持久化。若实际成交只生成一个反向子单，
继续使用根链号；若拆成 near/far 或更多层，则按 `_1`、`_2`、`_3` 顺序建立独立分支链。
账本按每个子单的实际 size 权重，将同一笔 P0/P4 市价成交的数量、手续费和 `closedPnl`
分摊到各分支；查询界面只显示并统计该订单自己的分支，不再合并兄弟分支。
P5 平移保留原 BUY/SELL 分支链。P5 债务重组还会写入独立的 `grid_p5_debt_transfer` 审计事件和 Grid 状态历史；链 A 获得的估值盈亏调整与链 B 承担的调整等额反向，因此两链合计不变。网页与运行判断按“净成交数量 × 当前中间价 + 累计成交现金流 − 累计手续费 + 累计债务转移净额”计算当前链盈亏；未闭合链也可得到按中间价假设平仓的估值盈亏。只有净成交数量归零且估值盈亏非负时才允许链终结。账本原有的 `incremental_cash_after_fees` / `profit_recognized` 仍表示已闭合的已实现现金盈亏，不能与当前估值混称。P6 合单不会建立聚合经济链；交易所 OID 通过逐链分配表映射回原有链。
worker 启动时会为尚未关联的 active 单及 P3 `margin/chain_debt` 队列项补链号：
优先按 birth intent 或来源 OID 归链，没有来源时使用持久化 `p3_queue_seq` 生成稳定链号。
`p3_queue_seq` 只负责队列顺序，与 `economic_chain_id` 是两个独立字段。
只有买卖净成交数量回到 0 的链才进入 `flat_incremental_cash_after_fees`；
`incremental_cash_after_fees` 与 `profit_recognized` 仍是已闭合链的已实现现金口径。
运行时和网页另按当前中间价计算即时链盈亏：净成交数量 × 当前中间价 + 累计成交现金流
− 累计手续费 + 累计债务转移净额。未闭合链的 `unclosed_cash_flow_after_fees`
仍只记录现金流分量，不等于链盈亏；对应浮动估值需要加回当前净仓位价值。交易所的
`closedPnl` 仍单独保存，便于和这项按中间价的假设平仓估值对照。

服务器默认每五分钟运行一次：

```bash
systemctl status simple-hyper-economic-ledger.timer
systemctl start simple-hyper-economic-ledger.service
```

持久化结果：

- SQLite 明细：`/var/lib/simple-hyper/grid-economic-ledger.sqlite3`
- JSON 摘要：`/var/lib/simple-hyper/logs/grid-economic-ledger-summary.json`

本地只读验证、不请求交易所：

```bash
python3 grid_economic_ledger.py --no-fetch \
  --audit-path /path/to/trail-action-audit.jsonl \
  --state-path /path/to/server_batch.json \
  --db-path /tmp/grid-economic-ledger.sqlite3 \
  --summary-path /tmp/grid-economic-ledger-summary.json
```
