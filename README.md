# Bybit 基差机器人 v3

主程序 `basis_bot_v3.py` 包含交易逻辑、实时行情、评分、下架检查和 Telegram 通知。使用 Python 3.10 或更新版本。初次启动默认模拟，不需要交易所密钥。原有 1 倍单向永续、单组持仓、现货委托 10 至 30 USDT 和每日净亏损 5 USDT 停止开仓的设置均保留。

## 先看运行效果

解压后进入所在目录。命令示例适用于 Bash。Windows 可把 `python3` 换成 `py -3`，用 PowerShell 的 `$env:变量名="值"` 设置环境变量。

```bash
python3 basis_bot_v3.py --demo
```

这条命令只跑合成数据，不联网、不读取账户、不发送通知。示例中 ALPHA 的基差 6%，得分约 87.68。BETA 的基差 8%，点差大、深度较差，得分约 57.45。GAMMA 和 DELTA 没达到各自的动态门槛。所有示例仅用于解释程序。

安装实时行情依赖，再按需求选一条命令。没有安装依赖时程序会提示并使用定时 REST 扫描。

```bash
python3 -m pip install -r requirements.txt
python3 basis_bot_v3.py --rank
```

| 命令 | 执行内容 |
| --- | --- |
| `python3 basis_bot_v3.py --demo` | 离线评分演示，不写状态 |
| `python3 basis_bot_v3.py --rank` | 只读扫描主网公开行情一次。使用模拟费率和模拟本金，不读取交易账户、不写仓位、不发通知 |
| `DRY_RUN=1 python3 basis_bot_v3.py --once` | 模拟执行一轮，可能修改模拟仓位，使用 REST |
| `DRY_RUN=1 python3 basis_bot_v3.py` | 持续模拟，启用实时行情和定时复核 |
| `DRY_RUN=1 python3 basis_bot_v3.py --audit` | 在原进程结束后查看模拟状态及单边暴露指标 |
| `DRY_RUN=0 python3 basis_bot_v3.py --live --resolve-manual` | 人工在交易所处理完 `MANUAL` 仓位后，联网核实无挂单与合约残仓并安全同步 `dust` 归档解锁 |
| `python3 basis_bot_v3.py --telegram-test` | 只有配置并启用通知后才向指定聊天发送一条测试消息，不访问交易所 |

## 配置

程序从环境变量取值。`config.example` 仅为 Bash 示例，不会自动加载。用默认参数不需要复制模板。有需要时，在本机私有目录中保存配置。

```bash
mkdir -p "$HOME/.config/bybit-basis"
cp -n config.example "$HOME/.config/bybit-basis/v3.env"
chmod 600 "$HOME/.config/bybit-basis/v3.env"
```

检查本机文件并填写要修改的项。只加载自己确认过的配置。不要把带密钥的文件发给他人。

```bash
source "$HOME/.config/bybit-basis/v3.env"
python3 basis_bot_v3.py
```

| 选项 | 默认值 | 说明 |
| --- | --- | --- |
| `BASIS_WS` | 1 | 1 开启双路公开 WebSocket，0 只用 REST |
| `BASIS_PRIVATE_WS` | 1 | 1 在测试网/主网开启私有 WebSocket 实时订单终态确认，断线自动回退 REST |
| `BASIS_WS_HOLD_MS` | 30000 | 双路公开会话均存活时静止侧买一/卖一最长保留毫秒数（4000 至 120000） |
| `BASIS_WS_LIMIT` | 40 | 实时关注数量，允许 1 至 300。过大会增加带宽和 CPU 占用 |
| `BASIS_SHORTLIST` | 8 | 每轮最多深度复核多少个初筛候选，允许 1 至 30 |
| `BASIS_MIN_SCORE` | 50 | 最低通过分，允许 0 至 100。降低分数也不能跳过资金、流动性和下架检查 |
| `BASIS_BLOCKLIST` | 空 | 额外禁止开仓的完整交易对，逗号分隔，例如 `ABCUSDT,XYZUSDT`。不会自动卖出已有持仓 |
| `BASIS_CONCURRENT_EXIT` | 1 | 1 启用智能并发平仓（正常深度同步提交、薄深度按名义额动态批次上限自动切分、单边盘口异常自动降级先平空单）；0 强制串行分步 |
| `BASIS_SALVAGE_PARTIAL` | 1 | 1 启用部分对冲保留（`TRIM -> OPEN`，仅卖出未对冲现货，保留达标对冲仓）；0 全部回退 |
| `BASIS_MAKER_EXIT_MS` | 0 | 常规止盈可选先挂 `PostOnly` 被动限价单等待毫秒数（0 至 15000，0 表示直接吃单） |
| `BASIS_HARVEST_FUNDING` | 0 | 默认 0 收敛即刻止盈锁利；仅显式设为 1 时才允许在结算前 3 分钟内暂缓收敛平仓以收取高额正资费 |
| `BASIS_MIN_BASIS` / `BASIS_EXIT_BASIS` | 0.04 / 0.015 | 最低开仓基差下限与目标退出基差基准 |
| `BASIS_MAX_ENTRY_FLOOR` / `BASIS_EVENT_BASIS` | 0.10 / 0.08 | 统计波动门槛封顶（10%，不降低刚性负资费成本线）与事件型大基差（`>= 8%` 且资费撑够 8 周期）快速放行线 |
| `BASIS_PROFILE_BARS` | 144 | 动态门槛滚动 5 分钟 K 线窗口根数（48 至 288，默认 144 根即 12 小时，避免旧高基差长期压制新机会） |
| `BASIS_STOP_MULT` | 2（模板推荐 3.0） | 基差扩大止损倍数（设为 `0` 可彻底关闭基差扩大止损，仅由强平保护与负资费保护接管） |
| `BASIS_PROTECT_POS_WIDEN` | 1 | 1 开启正资费逼空护盾：当资金费率 `>= 0` 且统一账户无强平风险时，拒绝在向上插针顶点盲目市价割肉 |
| `BASIS_WIDEN_CONFIRM_MS` | 180000 | 防插针持续确认毫秒数（默认 180 秒）：须盘口具备真实深度且连续超标满窗口才触发 `widened`，过滤瞬时假针 |
| `BASIS_MIN_NOTIONAL` / `BASIS_MAX_NOTIONAL` | 10 / 30 | 单笔现货委托金额上下限（USDT） |
| `BASIS_DAILY_LOSS_LIMIT` | 5 | 当日已结算净亏损停止新开仓限额（USDT） |
| `BASIS_MIN_TURNOVER` | 100000 | 现货 24 小时最低成交额门槛（USDT），过滤极低流动性币种 |
| `BASIS_MAX_MM_RATE` / `BASIS_MIN_LIQ_BUFFER` | 0.70 / 0.20 | 统一账户维持保证金率上限（70%）与空单距强平价最小安全缓冲（20%） |
| `PAPER_BALANCE` | 100 | 首次初始化模拟账户的 USDT 金额。重启不重置。`--rank` 直接读取此数值 |
| `PAPER_SPOT_FEE` / `PAPER_LINEAR_FEE` | 0.001 / 0.0005 | 模拟单边费率。账户模式查询账户费率并按实际费用结算 |
| `TELEGRAM_ENABLED` | 0 | 仅显式设为 1 才允许推送 |
| `TELEGRAM_BOT_TOKEN` / `TELEGRAM_CHAT_ID` | 空 | 机器人令牌和接收聊天 ID，支持数字或公开频道用户名 |

### Telegram

用 Telegram 的 [@BotFather](https://t.me/BotFather) 创建机器人，在目标私聊中向自己的机器人发送 `/start`。配置机器人令牌、目标聊天 ID 并显式启用。若不知道聊天 ID，可在机器人没有 webhook 且没有其他程序消费更新时，在本机读取最新消息。下面的可选命令只打印聊天 ID，令牌来自已加载的环境变量。请勿分享令牌或完整响应。

```bash
python3 - <<'PY'
import os, json, urllib.request
try:
    token = os.environ["TELEGRAM_BOT_TOKEN"]
    with urllib.request.urlopen("https://api.telegram.org/bot" + token + "/getUpdates", timeout=8) as r:
        messages = json.load(r)["result"]
    print([u["message"]["chat"]["id"] for u in messages if "message" in u])
except Exception:
    print("查询失败。请检查令牌、网络或 webhook 设置。")
PY
```

填好后重新加载环境变量，再执行 `python3 basis_bot_v3.py --telegram-test`。该命令会发出一条真实的测试消息。启用后，程序可推送已确认开仓、风险退出、最终净盈亏（含单边暴露时长与滑点）、日亏损限制、行情中断和待核账异常。模拟、测试网、主网带不同标签。通知可能含交易对、数量和盈亏，请确认接收人。只做单向通知，不接收交易指令。队列容量 96，每条最多尝试三次，遇到限流等待，失败或队列满时以日志为准。

## 核心功能与优化机制

### 1. 双路公开行情 + 私有 WebSocket 实时成交通知 + HTTP Keep-Alive

空仓时每 60 秒用公开行情扫描现货与 USDT 永续的交集。通过最低成交额筛选后，按当前基差选出默认 40 个交易对，同时订阅现货和合约的一级盘口。当双路连接均存活且有心跳时，允许静止侧盘口在 `BASIS_WS_HOLD_MS`（默认 30 秒）内与另一侧异动配对唤醒，不再漏掉“现货静止、合约脉冲拉升”的信号。

底层 REST 请求使用线程安全的 TLS Keep-Alive 连接池（只读 `GET` 空闲断连自动换新连接，`POST` 绝不重试），候选并发评估与底层并行请求采用独立双线程池隔离防互等死锁。建仓对冲阶段单轮并发融合账户核验与合约盘口拉取，同时在市场数据入口统一校验快照字段并将缺字段/异常行情归类为 `Wait`，超过 15 秒对冲窗口后不再等待无用行情预取，直接强制清退现货。在测试网与主网模式下，`PrivateStream` 同时订阅私有 `order` 频道实时接收订单终态，断线自动回退 REST 查询。

### 2. 智能并发平仓与部分对冲保留

- **智能并发平仓**：先判断是否已全部结清可进入 `SETTLE`；未平完时，正常深度下一次性将双腿唯一 `orderLinkId` 原子落盘并双线程并发提交。若 1% 盘口深度不足以一次吃穿，自动按深度与最小剩余名义额切分为多批并发平仓（100% 满额成交的计划分批记入 `close_batches`，按 `max(120, ceil(名义额/最小下单额)*4 + 20)` 动态设置防死循环上限，不消耗 3 次未满额异常重试上限 `MAX_CLOSE_TRIES`）；若余量过小、单边盘口故障或出现 0 成交/部分成交，自动降级为分步先平合约空单兜底。
- **部分对冲保留（`TRIM -> OPEN`）**：开仓阶段若合约限价 IOC 部分成交，只要已对冲数量满足最低名义额与动态基差门槛、且多余现货可独立卖出，程序仅卖出多余现货（`TRIM`）并将已配平部分转入 `OPEN` 持仓吃收敛收益，不再把已锁住高基差的仓位整笔割肉回退。
- **单边暴露与滑点监控**：自动按相邻成交流水区间无重叠累计单边暴露毫秒数（`exposure_ms`）、峰值暴露金额（`max_exposure_usdt`）以及进出场基差滑点（bps）。

### 3. 动态入场门槛与事件型大基差快速通道

读取最近默认 144 根（12 小时，可通过 `BASIS_PROFILE_BARS` 调整至 48~288 根）5 分钟现货和合约 K 线，按相同时间戳配对。只取已经收盘、相邻且最近连续至少 48 根的部分。样本不足或历史异常时不新开仓。

动态门槛拆分为**统计波动门槛**（按 `BASIS_MAX_ENTRY_FLOOR` 默认 10% 封顶，不再被历史高基差抬到 20% 踏空真机会）与**刚性成本底线**（`BASIS_EXIT_BASIS` + 双边往返费率 + 预估负资金费支出 + 0.5% 缓冲，**绝不封顶**以拦截高负资费陷阱）。当实盘基差 `>= BASIS_EVENT_BASIS`（默认 8%）、资金费撑够至少 8 周期且高于刚性成本底线 1.5% 以上时，启用事件型大基差快速放行，并在评分中按大基差幅度动态放宽波动惩罚（仍强制要求通过 1% 盘口深度与点差检查）。同所期现套利无需跨所充提币，因此不因充提通道维护拦截开仓。

### 4. 机会评分

先筛选满足原始条件的候选，对默认最多 8 个候选按实际拟投入金额做深度试算，选择通过最低分且情景净差为正的候选。分数相同按情景净额排序。执行前重新核验，条件变化时跳过。未选中交易对不会修改杠杆。

| 分项 | 上限 | 主要依据 |
| --- | ---: | --- |
| 情景净差 | 35 | 逐档有效基差减目标退出基差、交易成本、退出冲击，加预计净资金费 |
| 盘口深度 | 20 | 四个交易方向在 1% 价格带内的最薄深度相对于下单金额的倍数 |
| 买卖点差 | 10 | 现货与合约两侧点差之和 |
| 资金费 | 10 | 实际结算周期与预计经历的结算次数，正向贡献最多按 0.3% 计入 |
| 历史收敛 | 15 | 独立收敛事件的平滑比例与收敛速度 |
| 波动 | 10 | 基差离散度和现货价格变动（`> 8%` 大基差且资费安全时按基差幅度动态放宽容忍度） |

历史事件取基差由下向上穿越开仓门槛后 60 分钟内回到退出门槛或以下。窗口不重叠，观察期不足时剔除。历史收敛分使用 `(成功次数 + 2) / (事件次数 + 4)` 降低小样本影响。至少 3 次成功时用其中位用时估算资金费周期，否则用 60 分钟假设。

### 5. 自动排除下架风险、跨阶段防强平与防插针止损保护

- **官方下架公告与状态拦截**：每 5 分钟更新近 14 天的英文官方下架公告，核对现货与合约状态、交割时间、预上市标记、现货 ST 标记及本地排除名单。
- **跨阶段统一账户（UTA）强平防护**：在未决委托确认且账实一致后，为所有仍持有合约空仓的阶段（`TRIM`、`OPEN`、`EXIT`）实时检查账户快照中的 `accountMMRate`（默认 `>= 70%` 预警）与空单 `liqPrice` 距离（默认距强平不足 `20%` 预警），独立于公开盘口可用性；普通退出途中若风险恶化也会自动升级为紧急优先平空（并保留首次退出原因）。
- **防逼空插针基差止损（`BASIS_PROTECT_POS_WIDEN` / `BASIS_WIDEN_CONFIRM_MS`）**：期现 1:1 对冲持仓在资金费率 `>= 0` 且统一账户无强平风险时，默认开启正资费护盾，不在合约瞬时拉盘插针顶点盲目市价割肉；即便处于负资费环境，也要求 1% 盘口具备真实深度（`liquid=True`）且连续超标满确认窗口（默认 180 秒）才触发 `widened`。
- **涨幅修正止盈与资金费结算窗口感知**：当币价大幅上涨时按价格涨幅收紧收敛止盈基差并校验 `net > 0`，防止高价位退出费用与价差倒吞利润；临近结算前 3 分钟内，若盘口具备可执行深度且负资费恶化或将吞噬过半浮盈则提前逃生（`funding-imminent`）。默认收敛即刻锁利（`BASIS_HARVEST_FUNDING=0`），仅显式开启时才在临近高额正资费结算前短暂等待。

### 6. 通知与故障保护

交易所凭据和 Telegram 配置独立。消息按事件去重，网络发送在单独线程中完成。通知丢失不改变交易状态。程序停止后不会自动替你平仓。


## 从旧版升级

1. 停止旧版进程和自动重启服务，备份交易状态与日志。请先核对交易所现货、永续持仓、活动订单和最近成交。
2. **从 v2 / v3 升级时沿用原环境、原 API 密钥、原工作目录和原状态文件基准。** 本版完全兼容 `*.v2.json` 账本与进程锁，避免把旧仓当空仓。`STATE_FILE` 填写原基准路径，例如 `/opt/bybit/state.json`。不要填已经带模式后缀的路径。
3. 从首次上传的旧脚本直接升级时，主网启动会检查原 `STATE_FILE` 及 `/opt/bybit/state.json`。检测到旧实盘仓位、状态损坏或无法判断归属时停止，不会自动接管原始版本的仓位。
4. 单独设置 `DRY_RUN=0` 不会启动交易。`true`、`yes`、`on` 和 `1` 表示模拟。账户模式需显式选择目标环境。
5. 使用独立的 Bybit 统一账户及单向持仓模式。账户需要能返回可用余额和实际杠杆。避免同时运行其他交易机器人或手工改仓。风险筛选使用 Bybit 主网公开公告，测试网的私人请求及交易行情仅访问测试网。


## 测试网与只读对账

测试网和主网分别使用单独的密钥、状态和日志。测试网会在测试环境发送委托。只给脚本使用的账户开放必要的查询与交易权限，避免授予提币权限。密钥仅保存在本机，勿发给他人或放进压缩包。

密钥文件格式与原脚本兼容，也支持原先的 `result.accounts[0]` 包装格式。下方仅为占位示例。

```json
{"api_key":"YOUR_KEY","api_secret":"YOUR_SECRET"}
```

默认的测试网密钥路径为 `/opt/bybit/secret.testnet.json`。可自定义可写目录和凭据路径。先执行只读检查，再按需启动测试网。

```bash
export BASIS_HOME="$HOME/.bybit-basis-testnet"
export BYBIT_TESTNET_SECRET_FILE="$HOME/.bybit-keys/secret.testnet.json"
DRY_RUN=0 python3 basis_bot_v3.py --testnet --audit
DRY_RUN=0 python3 basis_bot_v3.py --testnet
```

主网使用 `BYBIT_SECRET_FILE`，默认 `/opt/bybit/secret.json`。主网和测试网默认工作目录均为 `/opt/bybit`，各文件名包含模式。自定义目录时留意先前导出的变量。可用 `DRY_RUN=0 python3 basis_bot_v3.py --live --audit` 只读核对主网。**只有显式选择 `--live` 且 `DRY_RUN=0` 并去掉 `--audit` / `--resolve-manual` 才会启用主网交易。** `--once` 仅允许模拟。只读检查验证当时能查询的状态，无法验证未来交易一定成功。

## 运行控制与故障处理

| 项目 | 行为 |
| --- | --- |
| `BASIS_HOME` | 模拟默认 `~/.bybit-basis`。账户模式默认 `/opt/bybit`。需可写。 |
| `STATE_FILE` / `LOG_FILE` | 兼容旧版路径变量，作为文件名基准。默认模拟文件为 `state.paper.v2.json` 和 `bot.paper.log`。主网、测试网分别带 `live`、`testnet`。 |
| `STOP` | 在工作目录创建同名空文件，阻止新开仓。仍会核查已发委托、处理已有风险和退出仓位。主网也识别 `/opt/bybit/STOP`。 |
| `HALT` | 创建后暂停后续交易动作，包含平仓。已发出的订单仍可能成交。不会撤单或平仓。 |
| `STOP_FILE` / `HALT_FILE` | 可指定控制文件的完整路径。移除对应文件后，下一轮检查时恢复。 |
| `--audit` | 不提交交易、不修改交易状态。仍会创建日志和进程锁。仅在原进程停止后使用同一状态路径。 |
| `--resolve-manual` | 当异常进入 `MANUAL` 并在交易所人工处置完毕后，核实无合约持仓、无活动挂单且**无可卖出现货（残量须低于最小下单额）**，按不超过 7 天的时间窗分段从 `execution/list` 合并人工成交后再核算完整持仓期资金费（查询超时保持 `MANUAL` 不误清；若经外部闪兑无成交明细则冻结当日新开仓，绝不将未知损益当作零），同步碎币 `dust` 并归档解锁为 `FLAT`。 |

- **超时或重启**　单腿或并发双腿下单前先原子持久化唯一订单号。优先读取私有 WebSocket 终态或查询实时/历史订单，只接收同一订单的最终成交。即使未查到订单也不会自动重发 `POST`。
- **部分成交**　现货部分成交按实际到账量对冲；合约部分成交优先裁掉多余现货保留已配平仓位（`TRIM -> OPEN`），不足最小保留额时安全回退。并发平仓若出现单边部分成交，优先消除裸空并修正剩余数量。
- **第三币种手续费**　若开启 MNT 等第三币种手续费抵扣，程序自动查询对应币种兑 USDT 卖一价折算手续费成本入账并继续对冲；仅当无法定价时暂停等待核查。
- **人工处理与恢复**　同一侧未满额成交的异常退出重试最多三次；正常 100% 成交的薄深度计划分批按名义额动态计算防死循环上限，不受三次限制。仍有未完成数量或现货低于可下单金额时进入 `MANUAL` 并持续告警剩余敞口。不要手工改写或删除 JSON、锁文件；人工在交易所平净残余合约、卖掉可卖现货并撤单后，执行 `--resolve-manual` 安全归档解锁。
- **状态绑定**　版本、运行环境和密钥标识绑定，并做 SHA-256 完整性检查及原子写入。

## 交易和记账规则

空仓每 60 秒扫描，持仓目标每 10 秒检查。每次只处理一个交易对。默认现货委托 10 至 30 USDT、现货 24 小时成交额至少 10 万 USDT（均可通过环境变量调整）、盘口价差不超过 2%、1% 深度中较薄一侧最多取一半。开仓基差默认至少 4%，负资金费下要求初始基差至少覆盖 8 个当前费率周期。

实盘以逐单实际成交额和手续费记账，现货基础币手续费只扣数量，MNT 等第三币种抵扣按实时汇率折算计入费用。资金费按账户流水收付并去重。低于一个现货数量步长且按买价不超过 0.10 USDT 的尾差单独记录于 `dust`。每笔净损益全额计入最后一笔委托完成日，按北京时间重置日统计。当天已结算净亏损达到限额（默认 5 USDT）后停止新开仓。

## 验证和限制

```bash
python3 -m unittest -q
python3 verify_partial_fills.py
python3 verify_ws_local.py
```

第一条运行 122 个离线测试（含 v2/v3 全部 98 项回归测试，以及智能并发平仓、私有 WebSocket、Keep-Alive 连接池、跨阶段 UTA 强平保护、防插针基差止损、事件型大基差放行、涨幅止盈、资费窗口、MNT 折算、`MANUAL` 七天分窗资金费闭环解锁与 A1–A4、B1–B9 极端故障注入回归等 24 项升级测试）。第二条在 120 组不同成交数量下复核部分对冲保留与并发平仓后的剩余现货和空仓守恒。第三条只连接自己创建的 `127.0.0.1` 临时服务，验证实际 WebSocket 建连、强制断线、重连和切换订阅。安装 `requirements.txt` 后可运行，缺失依赖会显示跳过。

模拟、评分和回测各有不同用途，程序依赖本地进程、交易所接口与网络，无法保证极端行情下两边完全同步成交。停牌、极端滑点或限流仍可能造成额外风险，单边仓位或异常告警需及时核查。

## 官方接口参考

[WebSocket 连接](https://bybit-exchange.github.io/docs/v5/ws/connect) · [实时盘口](https://bybit-exchange.github.io/docs/v5/websocket/public/orderbook) · [K 线](https://bybit-exchange.github.io/docs/v5/market/kline) · [公告](https://bybit-exchange.github.io/docs/v5/announcement) · [合约规格](https://bybit-exchange.github.io/docs/v5/market/instrument) · [下单](https://bybit-exchange.github.io/docs/v5/order/create-order) · [订单状态](https://bybit-exchange.github.io/docs/v5/order/open-order) · [成交明细](https://bybit-exchange.github.io/docs/v5/order/execution) · [资金流水](https://bybit-exchange.github.io/docs/v5/account/transaction-log) · [资金费结算规则](https://www.bybit.com/en/help-center/article/Funding-fee-calculation) · [Telegram 消息](https://core.telegram.org/bots/api#sendmessage)

