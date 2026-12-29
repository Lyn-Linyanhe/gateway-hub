# Changelog

## v1.14.1 · 2026-12-29

### 新功能

- **Trae 接入 Agent2API**：网关新增 `engine_kind: "a2a"` 适配层，Trae 的模型目录、账号列表和余额快照从 Agent2API 读取，并通过 `model_map` 把 Agent2API 的 `deepseek-v4.1-flash*` 映射回旧客户端使用的 `DeepSeek-V4.1-Flash*` 名称。Agent2API 管理接口访问控制开启后，网关用 API Key 即可读取 `/api/accounts` 与 `/api/accounts/usage/snapshot`；Trae 旧引擎已停止，凭证由 Agent2API 单边持有。

## v1.14.0 · 2026-12-29

### 新功能

- **小浣熊切换到 raccoon2api-hub（r2h）**：新增 `engine_kind: "r2h"` 适配层，把网关内部的 `/panel/api/*` 请求翻译到 r2h 的 `/admin/*`（overview / points / usage / requests / checkin / keepalive / scan / import / OAuth），健康检查走 `/health`，管理写请求自动带 `X-Raccoon-Admin`，签到结果支持 `manual` 标签。生图继续走 xhx2api `media_base_url`，不影响现有媒体链路。
- **用量页参考成本总额**：按官方价参考计算当前筛选内总成本与覆盖率，逐模型汇总增加合计行；Trae 的缓存命中按同账号、同 system 前缀、`n_msgs`/`prompt_tokens` 严格递增且间隔 ≤30 分钟的会话连续性推算（`cache_source=inferred_session`），上游真实缓存字段优先；同时修正 Trae 数值状态码、`priced=false` 时成本未知的口径。
- 官方倍率支持「本地推算缓存」：Trae 的 SOLO 通道不透传缓存字段，`cached_tokens` 恒为 0，直接按官方三档价重算会把成本按全价算、倍率压低两个数量级（实测 0.0013，真值约 0.015）。新增 `_infer_cache_tokens()`：同一 system 提示下 `n_msgs` 严格递增、`prompt_tokens` 递增、且两次请求相隔 ≤30 分钟即判定为续聊，上一轮 prompt 视为可复用前缀。仅在上游「全 0 命中」且识别到 ≥3 对续聊时启用，输出 `cache_source=inferred_session` 与 `inferred_pairs`，看板标注「（推算）」并在悬停说明推算依据；上游真报了缓存时不覆盖。
- 官方倍率查表改为大小写不敏感：Trae 用 `DeepSeek-V4.1-Flash`、WorkBuddy 用 `deepseek-v4.1-flash`，同一模型不再因写法差异漏配倍率。Trae 的行 `credit_reported=false` 是常态（无逐请求扣费），官方倍率只需要 token 结构，因此不再按 credit 过滤样本。
- 缓存未知时如实标注：小浣熊账单行没有 `cached_tokens` 字段（`None`，不是 0），也没有 `n_msgs`/`system_sha` 可推算。这种情况输出 `cache_source=unknown`，官方成本按全部未命中计价（高估），看板标「缓存未知（下界）」，不把它当成实测零命中。
- 补充官方价配置：`official_pricing.models` 增加 `sn-qwen4-max`（阿里云百炼，输入 10 元 / 输出 30 元 / 缓存命中 0.5 元每百万 token）。命中价为输入价的 5%，取自官方定价页 2026-11-17 的 web.archive.org 存档（现行页面已撤下该列、改指控制台），并有 LiteLLM PR#52334 的 $0.075/Mtok 交叉验证。
- 控制台新增「额度与倍率」独立页：把额度预估从总览卡片提升为单独视图，附带完整计算口径说明（单价来源、预计 token 口径、人民币折算、官方倍率算法）和「刷新数据」按钮。总览保留同一份预估的精简摘要，并加「查看完整口径与说明」跳转。渲染函数同时喂两个容器，非当前页也保持同步。
- 额度预估增加人民币性价比口径：config 新增 `account_purchase`（按平台配置买号价 `price_cny` 与初始积分 `initial_credits`），模型行输出 `rmb_per_100m`（跑 1 亿 token 需要多少元）和 `tokens_per_cny`，并保留 `rmb_per_mtok` 兼容字段；支持 `daily_checkin_credits`（可写数字或按 `cn`/`intl` 分区的映射）与 `checkin_days`（默认 20 天），再输出 `rmb_per_100m_checkin`、`tokens_per_cny_checkin` 和摊薄后的 `effective_rmb_per_credit`。`realms` 可限定采购方案适用的区（WorkBuddy 只买国内号时配 `["cn"]`，国际版账号不送积分，`-sg`/国际模型因此不出人民币价）。看板每个模型块同时显示裸买号价与「含签到 N 天」两行，平台头显示买号折算；另提供按 ¥/亿 token 升序的 `rmb_comparison`。只用于同一模型在不同平台或不同买号方案之间的比较；未配置采购信息时不出人民币字段，不拿官方充值价猜。
- 额度预估新增「官方 API 倍率」：config 新增 `official_pricing.models`（官方三档价 `cache_hit` / `cache_miss` / `output`，元/百万 token，可标 `band=peak/offpeak`），模型行输出 `official`（`ratio` = 我们 ÷ 官方、`official_cny`、`our_cny`、`hit_rate`、各档 token 数）。倍率**用同一批实测请求的真实 prompt / cached / completion 分别乘官方三档价累加**，再和买号摊分成本相除，因此缓存命中率天然一致，不需要假设，也不能用「我们的分/Mtok」直接除官方某一档价。看板模型块显示「官方 API ×0.033 · 高峰价 · 命中 91.6%」。缺官方价、缺收费样本或缺采购价时不出数。

### 媒体产物直链

- 生图产物改走网关签名直链：xhx2api 的响应回的是它自己的内网地址（`http://127.0.0.1:7867/v1/images/...`），本机能下载，但经 Cloudflare 隧道进来的客户端拿到 `127.0.0.1` 必然打不开。`_abs_media_url` 现在把「指向媒体引擎或环回地址」的绝对 URL 剥成网关路径并签名，新增 `_media_image_get()` 把 `/v1/images/{name}` 代理到媒体引擎。外部域名一律不重写——否则等于开一个无鉴权的任意 URL 代理。只放行白名单内的文件名（视频 `/v1/videos/*/content` 与图片 `/v1/images/*` 两类具体形态），不跟随跳转。
- 修一个直接链校验的 bug：`_media_download_allowed` 原来只按 `&gw_exp=` 切分，而路径没有查询串时生成的是 `?gw_exp=`，导致网关自己生成的图片直链自己拒绝。改成一条正则同时认两种分隔符。实测：生图返回网关直链、无 Key 可下载（757KB PNG）、篡改签名返回 401。

### 小浣熊每日积分领取（滑块验证码）

- 上游 2026-12-09 把每日积分改成「显式领取 + 阿里云验证码」：`setting_info` 的 `daily_point_claim.status=claimable` → `daily-claim/prepare` 拿 `claim_token` → `daily-claim` 带 `captcha_param`。匿名/脚本流量一律被判 `TRACELESS` → `F001`，只有**真实登录态 + 真实浏览器**能拿到滑块——不是拼图，就是「按住滑块拖到最右」；引擎里拿不到 `captcha_param`，所以引擎签到从此只会报「需要人机验证」。
- 网关新增通用的 `checkin.command`：上游配置该项后，签到改由外部进程执行，`/api/checkin/{platform}` 与每日 09:00 自动化走同一条路；未配置时行为完全不变（仍打引擎）。进程 stdout 里一行 `RESULT_JSON {...}` 是契约，计数与逐账号明细转成引擎的 JobResult 形状；超时按「结果未知」处理，不自动重试（可能已经领过）。
- free-riding-agent 侧新增 `devtools/daily-claim.mjs`：逐账号独立浏览器（同一浏览器连跑会在第 3 个号起偶发不渲染滑块）、账号 `access_token` 注入 cookie、点 `<button>` 元素领取（按坐标点会命中内层 SPAN，React onClick 不触发，表现为「点了没反应、零请求」）、人类化拖动（22–32 步 ease-out + 纵向抖动 + 末端微调），失败整轮重来。
- 跳过原因说人话：脚本没看到「领取积分」按钮时回查 `office/v3/setting_info` 的 `daily_point_claim.status`，已领报 `claimed`；`_raccoon_checkin_result` 增加「今日已领取」归因，不再一律写「未绑定设备」。
- 实测（5 个真实账号）：2026-12-09 全部领取成功，每号 +300、共 1500 分；其中 8329930 的 3000 分新人注册礼包同日到账。网关端点复测 5/5 `claimed`、`ok=true`，文案「跳过 5 个账号：5 个今日已领取」。

### 更换小浣熊引擎（xhx2api → free-riding-agent）

- **背景**：xhx2api 上游自 2026-11-26 起 13 天零提交，作者已不维护这条线（其本人的其他仓库仍在更新）；同时实测出三个会在真实账号上产生副作用的缺陷。改为对话走 [free-riding-agent](https://github.com/ThedoRap/free-riding-agent)（仍在维护），生图留在 xhx2api。
- 网关加一层引擎适配：`engine_request` 按 `engine_kind=fra` 做「端点 + 响应」翻译，把 FRA 的 `/api/accounts`、`/api/quotas`、`/api/logs`、`/api/logs/stats`、`/api/tasks/run` 映射回 `router.py` 里 31 处 `/panel/api/*` 的形状，调用方无感。未映射的路径返回空结构而非抛错——「顺便取一下」的可选端点缺失不该让整页失败。FRA 的 `/api/accounts` 不带余额（在 `/api/quotas` 里），overview 额外合并一次，配额端点失败时余额降级为未知、账号列表照常。
- 双引擎接法：上游新增一对媒体专用地址与凭据（`media_base_url` / `media_api_key`），对话走 `base_url`、生图走 `media_base_url`。没配 `media_*` 时行为完全不变。生图目录与「分/张」实测单价改从媒体引擎读——FRA 完全不暴露生图（目录里 0 个图片模型），单价只在 xhx2api 的图片生成账单里。
- 探活路径按引擎分：FRA 用 `/api/status` 且**需要 Bearer Key**（它没有免鉴权的健康端点），不再沿用 xhx2api 的 `/healthz`；否则平台卡恒显示 offline。
- FRA 的 `/v1/models` 是 45 渠道聚合且 id 自带渠道前缀，网关侧过滤只留 `xiaohuanxiong/` 并剥前缀——否则对外名会变成 `raccoon/xiaohuanxiong/sn-...`，且 kilo-free 等别的渠道模型会被挂到小浣熊平台下（实测 31 个里只有 9 个是小浣熊）。
- 端到端实测（真号）：对话 `raccoon/sn-deepseek-v4-1-flash-1017` 返回 200；生图 `raccoon/gpt-image-2` 返回 288KB PNG；平台卡 `health=True`、5 个账号、`balance_state=complete`。回归测试 179 个通过。

### 修复

- 小浣熊余量评估不再因 xhx2api 重启而退化成「样本不足」：`/panel/api/requests` 只读内存环形缓冲（重启即空），网关现在同时读取 xhx2api 按日归档的 `data/requests/requests-*.jsonl`，合并去重后再与积分账单/请求关联表匹配。归档目录优先取 upstream 的 `request_archive`，否则从其 `-config` 的 `state_file` 推导。
- 官方 credits / consumption_rate 倍率只保留在模型页展示，不再参与额度预估：上游没有把倍率的计费方案讲清楚，拿它乘平台均价属于推算，已从 Trae 与小浣熊的模型单价估计中移除；模型单价只认逐请求实扣，拿不到就保持「样本不足 / 待测」。
- Trae 没有逐请求 credit，但当单一模型占全平台 ≥99% token 时，用实测的平台实扣 ÷ 同期 token 代表该模型（`measured_dominant`），不再伪造一行「平台均价」模型；占比不足 99% 时仍保持待测，不按官方倍率拆分。
- 请求日志与归档都不可用时，平台均价回退到 `/panel/api/points` 的 `spent_7d` ÷ `/panel/api/usage` 近 7 日 token；只做平台级兜底，不按模型编造拆分。
- 限免请求不再稀释单价：国际版 `deepseek-v4.1-flash` 限免期（目录 `credits=x0.00`）的请求 `credit=0` 但 token 照记，之前这些 token 进了单价分母，把该模型单价从 4.19 拉到 2.13 分/Mtok、余量预测虚高近一倍。现在 `credit=0` 的行只用于标注「另有 N 条限免请求、M token 未计入单价」，不进分母；`credit` 未知的行两边都不进。
- 双区同名模型按区拆成独立行（如 `deepseek-v4.1-flash（国内）` / `（国际）`）：同一个 id 在国内和国际是两个出口，单价、余额、限免状态都可能不同。之前用国内单价乘双区合计余额，国际版限免期间那部分余额并不按这个价消耗，预测会失真。现在每区各用自己的实扣样本和本区余额；某区只有限免样本时单价留空并注明「收费期单价待测」。
- 同一区多个模型共用同一份余额时，预计 token 的说明里标注「与 N 个模型共用同一份余额，此数为独占该余额的上限」，避免把几行数字误读成可以相加的独立配额（如国际版 `deepseek-v4.1-flash-sg` 与 `deepseek-v4.1-flash（国际）` 是同一份钱）。

## v1.13.1 · 2026-12-05

### 修复

- WorkBuddy 签到状态改为 `credits.checkin.today_checked_in` 与 `lastCheckin` 的并集：余额快照停在签到前时，已签到账号不再一直显示「待签」；`can_checkin` 随之按「今天还能不能签」重算，与引擎 `can_checkin()` 的日期闸门一致。

## v1.13.0 · 2026-12-02

### 移除 qoder / qwenwork 平台

- 从 `config.json` 上游清单、看板入口、账号/模型/用量筛选、添加账号页、平台动作与自动化步骤中移除 Qoder 和千问办公；`check_engine_updates.py` 不再检查 qoder2api-hub / Buddy2api / qwenwork2api。
- 这两个平台此前已停用，但 `/api/platforms` 仍会串行健康探测两个已关闭端口（各约 2 秒），导致每次进设置页固定等 4 秒；移除后设置页平台来源从 4.1s 降到 40–80ms。
- 设置页的更新检测改为不阻塞切页：平台列表先渲染，GitHub 版本检查结果稍后异步填充，网关重启后首次进设置页不再等 4–10 秒。
- 引擎目录与账号数据未删除，仅从网关移除；需要回滚可恢复 `config.json.bak-20261202-remove-qoder-qwenwork`。

### CodeArts 切到 WorkBuddy 原生出口

- `codearts` 上游支持 `codearts_backend=workbuddy`、固定 `headers`；聊天/Responses/Messages 自动带 `X-Realm: codearts`，不再依赖 codearts2api 的 7866 端口。
- 账号状态改读 WorkBuddy `/codearts/overview`：逐账号返回余额、套餐、到期日、token 剩余与签到状态；余额快照不再是唯一来源。
- 用量页与额度预估改读 `/usage/recent?realm=codearts`：行里带 token 和逐请求 `credit`，CodeArts 首次可以算出实测“分/Mtok”；`/usage/recent` 同时需要面板会话与 API Key，新增 `engine_request(auth="both")`。
- 签到改走 `/codearts/accounts/checkin`（panel）；保活改走 `/codearts/keepalive`；旧 `codearts_credit_sync.py` 在 WorkBuddy 后端下自动跳过，避免与 WorkBuddy 争用同一个 refresh_token。
- `codearts` 平台不再由网关按 8788 端口猜测停止进程：共用 WorkBuddy 引擎时直接拒绝，避免误杀；启动日志会提示 codearts 与 workbuddy 的地址/Key/面板密码漂移。
- 旧 `codearts2api` 的启动配置、更新检查和文档入口已移除，server/credit/apply exe 已改名为 `.disabled-20261129`，只保留 `-login.exe` 供必要时重新 OAuth；目录/auths 仅保留回滚。
- 保留旧 codearts2api 为回滚路径；同一批 auths 不能同时给两边续期（refresh_token 单次使用）。
- 新增 `codearts_smoke_test.py`：WorkBuddy 升级/网关重启后检查健康、账号池、模型目录、真实聊天与平台状态；`--no-chat` 可只做无消耗检查。

### 多用户 API Key

- 新增用户 Key（`sk-gw-...`）：管理员 Key 仍是 `config.json` 的 `api_key`，用户 Key 只能调用 `/v1/*`，访问 `/api/*` 返回 403。
- 每个用户 Key 可单独设置每日 token 上限、每日请求上限、并发上限、每分钟请求上限与允许模型（支持 `workbuddy/*` 这类通配符）。
- 每日 token 用量按上游返回的 usage 统计，兼容 OpenAI / Anthropic 字段；上游不返回 usage 的请求只计请求数，由每日请求上限兜底。
- 控制台新增「API Keys」页：列表、新建、编辑、启停、重置、删除；完整 Key 仅在创建/重置时显示一次，存储只保留 SHA-256 哈希。
- 新增 `api_keys.json`、`api_key_usage.json`、`api_key_usage.jsonl` 运行时文件，均已加入 `.gitignore`；自更新发布包拒绝包含这些文件。

## v1.12.0 · 2026-11-19

### 控制台

- 新增深色模式：默认跟随系统 `prefers-color-scheme`，侧边栏品牌栏右上角一键切换并记住手动选择；首屏内联脚本在样式前应用主题，深色偏好下不闪白。面板、表格、胶囊标签、滚动条等改用主题变量，日志终端保持原有暗色。
- 「即将过期的积分」说明补充数据边界：qwenwork 上游不暴露过期时间；小浣熊上游返回的有效期为空（0），只在返回到期时间时才列出，两家以官方客户端为准。

### 修复

- Trae 缓存命中率不再被伪造成 0%：引擎在 SOLO 通道丢弃缓存字段时 `cached_tokens` 会留 0 占位，网关此前把它当成实测值，于是看板显示「缓存数据覆盖 100% / 命中 0%」并画出贴底曲线。现在与 `credit_reported` 同构处理——`cached_reported` 为假或整行 usage 缺失时 `cached` 置 `None`，看板显示「缓存未知」并把该平台归入「上游不回传缓存，无曲线」。旧行没有该键时沿用历史语义视为已报。Trae 额度预估同步改用 `consumed_amount` 计数器增量（余额差方案废弃）。

## v1.11.0 · 2026-11-19

### 网关自更新

- 设置页新增「网关自更新」卡片：自动检测本仓库 GitHub 官方正式版 Release（5 分钟缓存，可强制检查），展示当前/最新版本与可部署状态。
- 一键部署需显式确认：后台预检（拉取 tag 提交、解包候选、校验版本与示例配置、跑离线回归）通过后拉起独立更新进程，网关优雅退出，由更新进程 `git merge --ff-only` 到该 tag 并重新拉起、健康检查；失败 `git reset --keep` 回滚并恢复旧版。
- 部署边界：只认稳定正式版（拒绝 draft/prerelease/非语义化 tag）；只允许官方 origin 的干净 `main` 检出；`config.json`、`accounts/`、`auths/`、日志与缓存永不覆盖；解包有路径穿越与体积上限防护。
- 新增 `GET/POST /api/gateway-update`（POST 需 `{"confirm": true}`，202 + job 状态轮询）；新增 `gateway_update.py` 与 `test_gateway_update.py`，CI 纳入语法检查与自更新离线测试。

### 总览

- 增加小浣熊、Trae 的积分过期时间：小浣熊读 `/panel/api/points` 的积分有效期，Trae 逐个权益包读 `expire_time`。
- 「即将过期的积分」拆成「距过期」与「按当前速度可用」两列：前者是有效期，后者是上游按近期消耗外推，余额撑得比有效期久时积分会在到期日清零。
- 到期时间戳统一按秒归一（小浣熊凭证字段是毫秒），越界值丢弃而不是让整平台聚合失败。
- 小浣熊对账收紧：请求事件缺少账号时不参与账单关联；平台均价只计入唯一关联账单的扣费，来源不明的积分值不参与。

## v1.10.0 · 2026-11-19

### 平台与控制台

- 增加小浣熊、Trae 的账号／目录／用量接入与独立平台前缀。
- 增加平台启用／停用、启动命令编辑、受管理和外部进程识别；启用自动启动，停用过滤路由并尝试停止引擎。
- 增加 WorkBuddy 会话区域粘性、区域冷却及首字前换区重试。
- 改进用量筛选、错误和未知值展示，保留字段覆盖与样本依据。

### 计费与协议

- 额度预估按模型有效积分单价计算，不再将目录倍率当成绝对价或依赖固定缓存假设。
- 千问办公用钱包实测均价校准短样本相对价格。
- 小浣熊只在新请求与账单具有唯一关联时采用聊天扣费；旧历史不伪造补价。
- Trae 估值要求明确的 `credit_reported` 来源；没有该标记的引擎或历史行保持待测。
- 区分小浣熊桌面端 `raccoon_thinking_level` 与网页布尔开关，补充 Chat／Responses 的版本边界说明。
- 加强请求 framing、鉴权、回环转发及媒体路径的回归覆盖。

### 维护

- 整理安装、配置、计费与模型思考文档；忽略授权链接和本地代理产物。
- 修正 Buddy2api 默认相邻目录路径。
- 添加 Linux／Windows 离线回归 CI。代码上传不自动创建 Release。

## 已有版本

历史版本与提交可在 Git 历史及 GitHub Releases 中查看。Release 条目不表示已完成真实上游生成、计费或更新器回滚验证。
