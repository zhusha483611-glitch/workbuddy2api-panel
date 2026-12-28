# 模型原生能力保真｜迭代计划与多代理任务板

**目标：普通成功请求只生成一次，网关不替用户说话，不替模型决定是否继续。** 保真指可观察的输入、参数、工具、输出和终止语义，不承诺随机生成的文本逐字相同。

这是待实施的方案，不是当前版本的配置说明。范围为 `/v1/chat/completions`、`/v1/responses`、`/v1/messages` 和 `/messages`，包括流式、伪流式、非流式、托管工具及 Responses 续链。保留账号池、路由、会话粘性、缓存、预算、鉴权、限流、隐私保护和计费。不重写独立媒体接口、MCP、后台探针或 AutoBot。

| 阶段 | 首批并行 | 通过关卡后应能证明 |
|---|---|---|
| A 基线与契约 | A1、A2、A3、A4 | G1：策略、能力、测试和计量使用同一组定义 |
| B 停止隐式生成 | B1、B2、B3、B4 | G2：模型正常结束不再被网关续写 |
| C 还原输入 | C1、C2、C3、C4，空位补 C5、C6 | G3：请求不被静默改写或裁剪 |
| D 工具与协议 | D1、D2、D3、D4 | G4：禁令有效，工具回执不能变成用户指令 |
| E 重试、路由与计量 | E1、E2、E3、E4 | G5：每次上游调用都能解释和核对 |
| F 交付 | F1、F3、F4、F5 | G6：跨协议验收通过，配置可迁移、可回滚 |

## 启动与恢复

把下面一段交给具备子代理能力的主代理即可。主代理是唯一调度者、合并者和任务板写入者。

```text
执行 plans/native-fidelity/README.md。先读 AGENTS.md 和本计划，检查工作区与基线；在隔离的本地集成分支工作。
运行 python3 plans/native-fidelity/next.py。先复核 REVIEW，再将 NEXT 各行分别派给独立子代理（最多 4 个并发）。
主代理执行 G 开头的关卡。按本文审核、合入、记证据，失败退回小修，完成一项立即补位。
每次变更任务状态及恢复会话后重算队列，不等用户逐批确认。持续到 COMPLETE 或确实无可推进任务。
不跳过失败，不自行扩大权限，不接真实上游、不动生产配置、不部署、不推送、不发版。
最后提交本地变更清单、各关证据、剩余阻塞/未验证项、迁移与回滚说明；不把计划误报为实现。
```

- 范围基线 `4ea2c16`，Go `1.26.10`。制定计划时在 `git archive HEAD` 的干净临时副本跑过 `go test -count=1 -timeout=180s ./...` 及 CI 的 `TestOfficialParity`，均通过。开工时记录实际基线 SHA，若有漂移重新核实以下调用点并重跑；不要用旧结果替代验收。
- 只在已获准的本地开发范围内操作。先保存计划与任务板，使独立工作树能读到同一版契约；用户未提交的改动不能一起带入。每项从已审核的集成基线建立独立工作树，例如 `git worktree add -b fidelity/A1 ../fidelity-A1 <base-sha>`。没有分派工具时，主代理按同一队列串行执行并独立复核，报告实际并发度，不假称调用过子代理。
- `next.py`（Python 3.9+，仅标准库）是只读排程器，不启动模型、不执行补丁、不自动批准。**第一次应返回 A1、A2、A3、A4**。它只读下方任务表，不依赖聊天记录、临时文件或外部服务。用 `python3 -B plans/native-fidelity/next_test.py` 验证调度规则。

## 首先冻结的产品契约

1. **行为策略独立于 `prompt.mode`。** 拟新增 `behavior.mode`（`native` 默认、`enhanced` 显式）与 `behavior.allow`（默认空、按能力授权）。仅 `enhanced` 且能力列入清单、原有对应开关未禁用才生效。清单使用 `prompt`、`history`、`thinking`、`budget`、`narration`、`toolonly`、`length`、`browser`、`starved`、`markup`、`hosted_search`、`hosted_image`；未知值拒绝，空清单不增强。旧 `true`、零值 `NarrationOff=false` 或 `passthrough` 都不是授权。管理员选择增强不代表用户授权执行工具。
2. **迁移不丢配置。** 读取旧文件时先判断字段是否存在，再走 `Default`、环境覆盖及 `FillMissingConfigKeys`。缺新字段走 native，保留旧值并明确提示哪些不生效；旧的 `custom/append` 可能承载强制规则，升级检查必须明确告警并在未确认迁移时阻止带冲突配置上线。新策略第一版与 `prompt.mode/file` 一样重启生效；面板显示已保存与运行中两套值。热改不能让一条请求中途切换策略。回滚使用升级前二进制和配套配置副本，不靠重置用户配置。
3. **一个请求只解析一次策略。** 在协议转换、工具探测和图片整形前固定，沿 `Handler`、请求上下文、`ChatMeta`、出站及回程传递。不得依赖开启 `RequestLog` 才生效，不在共享 `upstream.Client` 上逐请求改开关。后台辅助调用另行识别。native 走基础传输路径，不是进入全部增强后逐条猜测是否要跳过。
4. **兼容不等于改写意图。** 允许无损字段映射、合法角色对应、压缩编码、SSE 分帧、心跳和必要的安全校验。禁止补写角色指令、改变优先级、吞掉历史/图片、模拟工具协议、抬高显式预算、替用户开启思考、把文本解释为授权。缺省参数不替模型决定。保护性脱敏继续有效；若强制策略与请求不兼容，明确拒绝，不移除保护后重试。
5. **不能表达就明确失败。** 能力区分支持、不支持、未知。已知不支持或适配过程必然有损，执行任何副作用前给出对应协议的参数/能力错误；未知但可无损传送则交给原模型，保留真实拒绝，不猜能力。缺 system 不自动补指令，`developer` 不静默升降级。内容/权限拒绝不改写指令重试，任何模式都不得把外部数据提升为用户授权。
6. **工具与重试。** `tool_choice=none` 优先于历史、工具声明和任何增强；禁止发起探测、执行工具或催促。客户端明确声明托管工具也须同时满足管理员授权，否则无损转发或明确不支持。只有确认未被接受或有幂等保证的同语义请求才可按既有上限退避重试。首字节超时、伪流式尚未发正文均不证明没有生成。见到内容、工具分片、已执行副作用或收到取消后不得盲重放。
7. **计量可核对。** `attempts` 保留旧口径；模型出站尝试按实际传输边界计数，区分首次、重试、辅助探测、续写。工具执行单计，不能把 HTTP 尝试当作已计费生成。记录原始与返回终态、实际模型、输出用量与各段已知账单用量、变换原因和耗时，未知不填成零。新增观测默认不含正文、推理、工具参数、图片、密钥或完整请求体。

## 主代理执行规则

1. **认领。** 依赖全部 `DONE` 才能派工。每次先将分派项改为 `RUN`，末列写 `代理名;基线SHA;工作树`，再发任务。`NEXT G…` 由主代理认领，不外派。写锁相同不可并行，即使改的是不同行。表中范围加本项独有测试文件是可写上限；旧行为测试随改变行为的任务同批迁移。共享测试、构造器、公开签名有冲突先报告，由主代理调整依赖或接线。不得在分支留下等后面关卡才能通过的红测。禁止顺带重构、引入新运行时依赖或修改其他任务的断言。
2. **交付。** 子代理提交独立补丁或本地提交及测试证据，主代理将状态置 `REVIEW`，保留锁。核对 `git diff <base>...<tip>`（未提交补丁另查新增文件），阅读调用方和失败出口，确认没有丢失校验、吞掉错误、重复计费、未声明写入或测试降级。独立重跑目标用例，检查确有测试执行，不能只看退出码。
3. **审核。** 通过后由主代理逐项合入隔离集成分支，在合并后的代码重跑相关包；确认无冲突才记 `DONE`。末列写 `补丁或提交引用;实际验证结果;主审结论`，简写可指向主代理维护的下方记录。未通过给出 `路径:函数 + 反例 + 预期 + 复现命令`，退回 `RUN`，不让后继提前开工。主代理亲写的关卡接线需另一个只读审查者核对，无法分派时执行独立第二遍差异与反例检查并注明。
4. **推进。** 每次审核后重新运行排程器。一个阻塞不停止无关任务；同一失败两轮未解决由主代理复现、接管或拆小。确需用户决策/权限时先停写并交还写锁，再改 `BLOCKED`，末列记录阻塞、保留的补丁、最小解锁条件。解锁后基于最新集成状态重审差异，改回 `TODO`。无可做任务时等待在跑代理，或一次性列出阻塞，不空转、不越权。恢复时先对照工作树和证据，失联任务先回收再重派；已通过项被推翻，连同依赖它的项一起重开。
5. **收口。** `G1` 至 `G6` 由主代理独占执行，每关完成后记录可回退的本地检查点。未通过前不进入下一阶段、不把半接线模式交付给用户。只有最终关和全部任务有审核证据才算代码迭代完成；发布和真实模型实验另行授权。

### 子代理任务模板

```text
你负责 <ID>，基线 <SHA>，工作树 <PATH>。读 AGENTS.md、plans/native-fidelity/README.md 的契约、本行、依赖证据和验收矩阵。
写入仅限 <文件/测试列表>，不改任务板、生产配置、凭据、发布流程或他人补丁；不发真实请求、不启动生产服务。
先查所有调用方和现有测试。用最小反例证明问题，再做最小完整改动，补正反例，按本行测试组执行。
完成后返回：ID / 基线与补丁引用 / 改动路径 / 变更前后可观察差异 / 实跑命令及结果 / 风险与回滚 / 需主代理接线项。
如遇接口或写锁冲突，只返回证据与需要的最小变更，不越界写文件。不得自行批准或领取下一项。
```

## 任务板（唯一进度源）

`S` = `internal/server`，`U` = `internal/upstream`，`P` = `internal/panel`，`C` = `cmd/server`。同包省略 `.go`。验收列末尾的字母为下方测试组。每行一次派工，若超出一个可独立复核的补丁，由主代理在对应关卡前增行并补全依赖。G1 先约定 D3/D4 共用的 `hostedProbe` 与结果配对接口（D3 独写），以及 E3/E4 共用的 A4 计量字段。旧测试的共享夹具在 G1 统一调整，子任务只改本项独有用例。状态限 `TODO / RUN / REVIEW / BLOCKED / DONE`，列内不要使用竖线。

<!-- queue -->
| ID | 状态 | 前置（逗号分隔） | 写锁 | 可写范围与任务 | 独立验收 | 派工或审核证据 |
|---|---|---|---|---|---|---|
| A1 | DONE | - | fixtures | S 新增保真测试夹具，复用 `fakeContinueUpstream`、`reqBody`、`testPoolWith`；重建下方 16 个场景 | 真实 Handler 到假 Transport，可检查解压后的逐跳请求、终态和回放；旧行为先作特征测试，不依赖临时文件。S | 5adc03b;16×3 + S 两次通过;复核通过 |
| A2 | DONE | - | config | C/config、`config.example.json`、`internal/livecfg`：策略解析、零值、授权清单及旧配置迁移判定 | 缺键、旧 true、非法值、显式关闭、环境覆盖、重复补键、敏感字段不落新日志；示例键齐全。C | 5c63551;C 两次通过;复核通过 |
| A3 | DONE | - | client | U/client、global_models、model_catalog、effort_catalog：沿用 ModelInfo，区分已知与缺失，按域/模型/版本取能力 | 两域同名不串；工具、图片、推理、上下文和输出上限含缺失样本；无依据的能力不得标支持。U | d7167d0;U 两次通过;复核通过 |
| A4 | DONE | - | event | `internal/reqlog`：扩展 Event，定义逐请求计数、终态、变换原因、耗时及用量口径 | 新旧 JSONL 均可读，未知与零可区分，旧 attempts 不变，默认无敏感内容。O | 94bd2fe;O 两次通过;复核通过 |
| G1 | DONE | A1,A2,A3,A4 | main | 主代理：冻结接口并接线 C/main、S/handler、U/headers、client、payload；固定请求策略、观测传递点和有损转换错误；共享旧测试改用显式增强夹具 | 入口早于托管探测，RequestLog 关/开、热改中请求、裸 NewHandler、辅助调用均有测试；接口可编译，未上线。C S U O | 9420de1;C S U O 两次通过;主审通过 |
| B1 | DONE | G1 | reader | S/continue、browser_complete、narration、toolonly、starved：隔离基础帧处理和增强判定 | Native 不进换段决策，也不提前吞浏览器标记；粘帧、注释、心跳、取消、Close、usage 仍正确。S | b558434;S 修复后两次通过;复核通过 |
| B2 | DONE | G1 | sse | U/sse、sse_frame_split、truncation、thinktag：审查流式、聚合、合成流的终态生成 | 分清 length、无终态 EOF、显式错误、仅 DONE；不把故障当正常完成，不交付半截可执行调用。U | fb55b00+245ed3c;U 返工后两次通过;复核通过 |
| B3 | DONE | G1 | handler | S/handler、rescue、`internal/prompt`：隔离系统提示词改写、角色变化、失败策略学习与回放 | Native 不补/覆盖指令；旧缓存不影响新请求；拒绝如实返回，不通过改写指令重新提交。S | a861afd;S 两次通过;复核通过 |
| B4 | DONE | G1 | payload | U/client、payload、sanitize、主代理 B4 接线 S/handler（仅去除入站 BOM）：检查第二次 global 兜底、角色归一和消息/工具文本处理 | 两域 system 缺失、多条、developer、普通身份文本均不静默改变语义；脱敏和边界校验有效。U | a412edb;U 两次及 server 通过;复核通过 |
| B5 | DONE | B1,B2,B3 | handler | S/handler：接通真流、伪流、同步三条分支；关闭未授权的空答换号、关思考重发和浏览器重发 | 三路径正常 stop/length/仅推理不二次生成，保留客户端取消、首帧错误、账单和租约释放。S | a45f79f;S 两次通过;复核通过;a45f79f |
| G2 | DONE | B4,B5 | main | 主代理：补齐 A1 的 Native 与显式增强对照，复核原有续写、计费和提示词测试 | 16 场景连续跑 3 次，核对真实出站消息与调用数；不能删反例或靠全局测试默认开启增强。S U | ec98243;矩阵×3、S U 两次通过;主审通过 |
| C1 | DONE | G2 | payload | U/payload、thinking、effort_policy、output_budget、payload_extras：按模式隔离思考注入、档位降级和预算抬升 | 缺省、显式 off、档位、预算别名、采样、stop、summary、超限分别测；不支持时不静默改值。U | 3115fe8;U 两次及 S 定向通过;复核通过 |
| C2 | DONE | G2 | pairing | U/tool_pairing、reasoning_mirror、empty_text_part：识别无损修复与有损历史 | 合法多轮/并行结果不丢不乱；孤儿、重复 ID、缺失字段不可恢复时明确报错，不伪造推理。U | 87b7b1e;U 两次通过;复核通过，G3 接线 |
| C3 | DONE | G2 | handler | S/handler、shape、U/aftertools：禁止静默丢图、插空 assistant 及历史修复记忆跨模式生效 | 超体积给 413；重复图、工具后 user、旧记忆、11153 失败不改写历史重试。S U | f92c10e;S U 两次通过;复核通过 |
| C4 | DONE | G2 | meta | U/conv_fields、cache_key、`internal/session`，主代理接线 S/continue、browser_complete、fidelity_test、U/payload_extras（仅来源标记）：区分实际用户轮次与内部事件 | 合成内容不标 `startsNewUserRequest`；真实轮次、原缓存键、稳定前缀和会话隔离均保留。U | c3f9389;U 两次及 S 定向通过;复核通过 |
| C5 | DONE | G2 | responses | S/responses 入站和续链，主代理接线 U/tool_pairing（只导出 C2 校验供协议适配器复用）：instructions、agent_message、孤儿回执、工具图、摘要与多模态来源 | 不把数据升级为 user/system 指令；可表达则保留，不可表达则拒绝；续链、取消、不存储路径正确。S | 09a9a5b;S U 两次通过;复核通过 |
| C6 | DONE | G2 | messages | S/messages 入站，主代理删除 S/responses 共享图片占位常量：system blocks、tool_result、图片、文档、thinking 和结构化输出 | 工具结果与真实用户补充不混淆；不插入不可用工具的 system 说明；不丢参数或数据。S | 599dd50;S 两次通过;复核通过 |
| G3 | DONE | C1,C2,C3,C4,C5,C6 | main | 主代理：接通 U/payload 历史校验、`trimHistory` 门禁、来源元数据及适配错误出口；S/handler、messages、responses、searchtool、imagetool 统一准入、域和轮次来源 | 对比三协议转换后再出站的语义；整轮超限不裁剪，早期拒绝不消耗工具预算；补热路径解析次数回归。S U | 8e2bbca;返工后 S U 两次通过;主审通过 |
| D1 | DONE | G3 | payload | U/payload、kimi_tools、client 仅 prepareKimiTools 调用：规范原生工具定义、选择策略、并发限制、Schema 转换 | `none/auto/required/指定工具`、嵌套和递归 Schema、参数精度；不以文本模拟缺失能力。U | bd9ccba;NativeTool 5 项、U 及合入后 S U 通过;主审通过 |
| D2 | DONE | G3 | handler | S/handler、U/dsml、sse：限制正文转工具与终态改写 | Native 普通 JSON/XML/代码示例保持正文；显式兼容仅处理已验证格式和已声明工具，三路径一致。S U | 9de241f;Markup 三路径 45 项、S U 两次通过;主审通过 |
| D3 | DONE | G3 | search | S/searchtool：托管探测与执行边界，保留真实 assistant 调用和配对 tool 结果 | 禁用、none、未声明均零探测；多轮、并行、失败与取消有配对结果或错误；最终不注入 user 指令。S | fd04ea2;托管批次/配对/取消及 S 两次通过;主审通过，G4 接线显式错误 |
| D4 | DONE | G3 | image | S/imagetool、images 仅托管专用 imageGenerate：保留真实调用 ID、结果及客户端交付项，去掉伪用户交付说明 | 假出图成功/失败/取消/预算拒绝；不重复生成、不泄露原始图片到诊断，不执行未授权操作。S | bed0483+d3dd7ca;托管重放退回后 13 项、S 通过;主审通过，G4 接线探测错误 |
| D5 | DONE | D1,D3,D4 | responses | S/responses：托管入口、custom/namespace 工具与回程事件 | 探测前检查权限、能力、预算；工具参数可逆，截断不可执行；`response.incomplete`、存储和重放一致。S | b842fde+c1a3a92;ResponsesD5 八组及 S 返工前后、集成通过;主审通过 |
| D6 | DONE | D1,D3 | messages | S/messages：服务端工具入口、选择限制和回程块 | `disable_parallel_tool_use` 不丢，`tool_use_id` 对应，`max_tokens`/`tool_use`/`refusal` 及 SSE 收尾正确。S | 4c19bbb;D6 四组与 S 两次通过;主审通过 |
| D7 | DONE | G3 | reader | S/continue、toolonly、narration、browser_complete：增强模式也必须尊重结构化工具禁令 | `none` 加工具历史、短答与 20k 用量不触发催促；不以文本推断授权，不能扩张客户端工具权限。S | a55dd50;ReaderTool 13 项及 S 两次通过;主审通过 |
| D8 | DONE | D1,D2,D7 | handler | S/handler、U/sse、truncation：统一三条回程对上游原生工具批次的显式禁令、点名、并发约束，防误交付；本项专属测试与 continue_test 中断流断言 | 上游违背 none、点名或禁并行时无可执行片段，正常原生调用仍交付；三路径一致。S U | 50a6920+86fd6b8;NativeReturn 45 项、Legacy/Choice/Flush、S U 两次通过;主审通过 |
| G4 | DONE | D5,D6,D8 | main | 主代理：串联托管入口和出站工具约束；核验路由、权限、预算均先于副作用 | 增强授权缺一即失效；外部结果内含指令仍是数据；混合工具及不支持组合明确失败，无重复执行。S U | a3af61a;117 项、S U 两次、定向 race 77 项;独立返工复核与主审通过 |
| E1 | DONE | G4 | handler | S/handler、advisory、backoff，S/continue:frame 仅粘帧否决、U/sse、truncation、timing 仅重放否决与原文传递：核对传输、上游错误、首帧否决、空流的重试资格与上限 | 确认未接受才安全重试；已发请求超时、部分输出、断流、取消、内容拒绝不盲重放；租约不泄漏。S | 5760024+2188e73;定向 137 项、race 22 项、S U 合入前后通过;主审通过 |
| E2 | DONE | G4 | listing | S/listing、codexmodels、modelsdev_shape、realmroute：按 A3 能力生成目录及候选判定 | 工具、视觉、并行、结构化、推理等硬约束不因切换域/别名而丢失；未知不充当可用备选。S | 1faadf6;E2、目录路由与 S 合入前后通过;主审通过 |
| E3 | DONE | G4 | client | U/client、timing、proxy 与 internal/proxypool/transport（只接模型尝试边界）：在真实模型出站边界记录每次调用的来源、时延、结果与原始终态 | 请求构造失败不计已发送，传输失败不计已生成；并发、超时和取消不串号或双计。U | 6218506+97ba4ce;TestAttempt、定向 race、U 合入前后及 S U 集成通过;主审通过 |
| E4 | DONE | G4 | event | S/logging、metrics_prom：沿用 requestTrace，关联 A4 的观测字段与请求归档 | 关日志不改变行为；缺失值区别于零；旧统计兼容，日志和指标不含正文或高基数敏感标签。O S | bc0fc15;E4 四项、O S 合入前后通过;主审通过 |
| E5 | DONE | E1,E2 | handler | S/handler：把同一能力判定接到路由、别名、主动降级、模型限流和无账号备用出口 | 仅明确允许且能力满足才切模型；点名模型不静默替换；不兼容则保留原错误，记录实际服务模型。S | 16c9212;定向 77 项及 race、S 合入前后通过;主审通过 |
| E7 | DONE | G4 | reader | S/continue、starved、browser_complete、toolonly、narration：停止增强分段断流盲重试及失败后再次换段，拒绝与终态冲突不得增强 | 主段/后续段无终态、失败降级、拒绝均不再发，合法 length 仍可显式续写；保留已计费用量与取消。S | dc245e4;E7、Continue、ReaderTool、S 合入前后通过;主审通过 |
| E6 | DONE | E3,E4,E7 | reader | S/continue、searchtool、images:imageGenerate；主代理接线 S/handler、logging、换段与探测调用点、U/timing 段内多帧用量、U/proxy 托管工具出站观测：分段、托管探测和工具执行分类记账 | 首次、探测、续写、被丢弃段、工具执行、关闭连接逐项核对；已知用量不漏不重。S O | bd32017+25816f0;TestE6 6 项及 hosted 4 项、U/S 合入全包 1630 顶层/2842 含子测试、定向 race 189/507、OfficialParity 通过;主审通过
| E8 | DONE | G4 | payload | U/headers、payload、reasoning_mirror、sanitize：在原准备过程内标记真实发生的增强变换；供 G5 接线 | 仅实际发生的 history、prompt、budget、thinking，Native/无操作不误报；纯原因码，普通请求不加整段解析。U | c97ac1a;E8 13 项、U 合入前后通过;主审通过 |
| E9 | DONE | E4 | responses | S/responses、messages：从协议实际交付出口记录归档返回终态 | Responses completed/incomplete/failed 与 Messages end_turn/refusal/tool_use/max_tokens/error 覆盖同步、流式和伪流，关日志不影响行为。S | 387da57;协议定向 104 项、race 13 项、S 合入前后通过;主审通过 |
| G5 | DONE | E5,E6,E8,E9 | main | 主代理：接通 S/handler 各路径、请求事件和最终账单，复核原始与客户端终态 | 用假 Transport 计数对账：普通 1、拒绝前 0、显式多段按实际次数；`attempts` 不替代真实调用数。S U O | b94c374+33fa5e9;定向 80 项、独立复验 50 项 ×3、S U O 及 race 合入前后、全仓与 OfficialParity 通过;主审通过 |
| F1 | DONE | G5 | panel | P/config、index.html、app.js、task_frontend_test 仅补表单桩，主代理接线 P/panel、C/main 与 livecfg/behavior（启动快照、有效授权名、保存保留数字）：模式、逐项授权、冲突提示、重启提示与生效策略 | Native 下增强不可误开；往返保存不丢未展示键、环境托管值或旧设置；键盘可操作。P C | be0fe7b → 05f13e0;复验 36 项、P C 合入前后通过;主审通过 |
| F2 | DONE | F1 | panel | P/index.html、app.js：在请求事件中显示变换原因、模型、终态、尝试与账单差异 | 新旧记录都能展示；未知不显示为零，转义动态内容；不需要开启上下文归档。P O | 5e19048 → bc3ae6c;复核 12 项、P O 合入前后通过;主审通过 |
| F3 | DONE | G5 | docs | 根 `README.md`：纠正提示词默认值，列模式、旧配置迁移、能力限制、回滚与自检 | 示例与 `config.example.json`、实际运行值一致；说明 native 不等于上游支持所有能力。C | 748505a → 0eff9fd;默认示例与 12 项授权比对、C 合入前后通过;主审通过 |
| F4 | DONE | G5 | fixtures | S 新增跨协议端到端测试：按矩阵覆盖三路径与状态回放、并发热改、断开和预算 | 断言原始输入、最终出站、下游事件、调用数、用量五个观测点；自带假数据，不需本机服务。S | f874bb3 → 692fe0c;定向与 race 各 105 项、S 合入前后通过;主审通过 |
| F5 | DONE | G5 | config | C 配置迁移与回滚演练测试：旧文件、新文件、保存、重启、损坏回退 | 临时目录演练两次升级和还原；强制规则不静默失效，无真实文件或进程变更。C | e3093ca;两轮演练、复核定向 ×2、C 合入前后通过;主审通过 |
| G6 | DONE | F2,F3,F4,F5 | main | 主代理：独立终审、清点入口与测试、执行最终门禁、记录可回退检查点 | 所有前置有证据；全量、竞态、夹具、构建、面板检查均通过；报告风险和未实测项，不自动发布。ALL | 5efa4d5+e9ced4a;ALL 合入前后通过，回退副本 120 项;主代理独立二审通过，限离线 |
<!-- /queue -->

## 必测反例与验收矩阵

**A1/G2 的 16 个场景**：对前 15 项分别记录第一跳请求、是否出现第二跳和客户端终态；第 16 项另发带 `previous_response_id` 的第二轮。假上游第二段可故意返回一个新的只读工具调用，绝不真的执行。旧版观察仅用于复现，不能当作 Native 的通过标准。

| 编号 | 夹具与操作 | Native 期望 |
|---|---|---|
| 01–03 | 原生 tools + `parallel_tool_calls=false`；把 API 模拟说明当普通文本；无工具历史的冒号结尾 | 保留协议与原文，不自行套提示词；角色无法无损表达则明确报错 |
| 04–05 | 工具历史 + `stop` 预告句，原 `narration_enabled` 分别开/关 | 均一次，原文和 stop 保留 |
| 06–09 | 工具结果在末尾，用户要求“仅回复已完成，不再调用工具”，首段 `已完成。` + stop；旧工具开关开/关、19,999 与 20,000 prompt tokens | 均一次，不产生新工具调用，绝不因多一个 token 改终态 |
| 10–11 | 同上加 `tool_choice=none`；正文“请确认后我再处理。” | 无工具催促；none 同时测增强模式；不替用户确认 |
| 12 | 未显式限额的正文 `length`，两个旧续写开关都关 | 保留截断，不转 stop |
| 13–15 | 单独 `::browser-complete` 流式/同步，两个开关关；同步预告句 | 保留可见正文，一次，不替浏览器推断任务完成 |
| 16 | Responses `store=true` 后续链，首轮预告句 | 两轮各一次，回放仅含真实输入输出，无合成消息、无拼接工具调用 |

- **成功样本**给可表达的合法输入（含需要的初始 system），另测缺 system 与 developer 的能力错误。比较角色、顺序、正文、图片、工具 ID、参数和预算，不比较时间戳、JSON 键顺序、gzip 字节或 SSE 分片边界。不要靠搜索固定提示词前缀代替结构比对。
- **F4/G6**：三协议 × 流式/伪流式/非流式；`/messages` 别名加冒烟。覆盖下表每个终态，并补 1k、50k、100k 短答，多个 choice（不支持则前置拒绝）、并行工具、历史回放、缓存键、传输失败、权限/额度拒绝、热改隔离。用确定性夹具，禁止耗费真实模型额度。

| 上游事实 | Chat | Responses | Messages |
|---|---|---|---|
| 正常结束 | `stop` | `completed` | `end_turn` |
| 输出上限 | `length` | `incomplete` + `max_output_tokens` | `max_tokens` |
| 完整工具调用 | `tool_calls` | `function_call` 等对应输出项 | `tool_use` |
| 内容过滤 | `content_filter` | `incomplete` + `content_filter` | `refusal` |
| 无终态异常断流、非法工具分片 | 明确错误或不完整，不能伪装 `stop` | 不能 `completed` | 不能正常 `end_turn` |

## 验证命令与交付

在仓库根目录使用隔离测试环境、临时配置、假账号与本地 HTTP 夹具。`GOPROXY=off` 仅禁模块下载，不是网络隔离；禁用真实探针，不使用工作目录中的 `auths/`、`data/`、`config.json` 或运行中的二进制。每项先定向跑新增用例，再跑验收列对应组；主代理在合入后的基线上复跑。

```bash
unset WB2A_LIVE WB_PROBE_AUTHDIR
export GOPROXY=off WB2A_NO_AUTH_MIGRATION=1
go test -count=1 ./cmd/server ./internal/livecfg                         # C
go test -count=1 ./internal/server ./internal/prompt                      # S
go test -count=1 ./internal/upstream ./internal/session                   # U
go test -count=1 ./internal/reqlog ./internal/usage ./internal/cachestat  # O
go test -count=1 ./internal/panel                                         # P
node --check internal/panel/app.js                                       # P
```

**ALL** 在上述环境中包含 P 的 JS 检查、面板操作冒烟、以下命令和手工审查。`TestOfficialParity` 是 CI 现有的出站头夹具测试，不代表真实模型效果通过；不要改夹具来掩盖回归。

```bash
git diff --check "${BASE_SHA:?先设置本轮起始提交}" HEAD
git status --short  # 不遗漏尚未纳入集成提交的变更
python3 -B plans/native-fidelity/next_test.py
go test -count=1 -timeout=180s ./...
WB2A_PARITY=1 go test -count=1 ./internal/upstream -run '^TestOfficialParity$' -v
go test -race -count=1 -timeout=360s ./cmd/server ./internal/livecfg ./internal/server ./internal/upstream ./internal/reqlog ./internal/panel
go build ./...
```

- 终审核对全部 `ChatStreamContext` 调用、`prepareBodyOpt`、`ensureConsoleSystem`、`filterBrowserContent`、`StreamHint`、`Aggregate`、`SynthesizeStream`、错误记忆回放和两种协议写回器。检查关闭/取消、响应已提交、隐私、旧账单、缓存隔离及已授权增强的独立回归。测试失败、零匹配、缺依赖或竞态未验证都必须如实记录，不能标记关卡通过。
- 回滚演练只在临时副本进行：保留上一关集成引用和旧配置副本，回退对应补丁与配置，复跑同一反例。不得重置用户工作区。真实 A/B、灰度上线、替换二进制、重启、打标签、推送是独立授权事项，不计入本轮离线 `COMPLETE`。获准后再固定模型版本与参数，对比直连/Native 的约束遵循率、工具成功率、重复调用、缓存、时延与用量；出现越权或额外生成立即停试。

## 主代理记录

每次交接在此追加一行：`ID / 基线 → 补丁或检查点 / 实际命令与结果 / 审核意见与返工 / 风险或下一步`。只留脱敏摘要，不保存真实会话。任务状态始终只改上表。

执行基线 `4ea2c16`，`fidelity/integration`；无子代理工具，主代理串行开发，在 `../fidelity-check` 以独立提交复核后快进集成。每行引用的命令组见上，均 `-count=1`，关闭真实探针、认证目录迁移与模块下载。

- A1 / 77fb540 → 5adc03b / `go test -count=3 ./internal/server -run '^TestFidelity'`、S 合入前后均通过。复核首跳角色、合成 user、真实终态和续链。现状含错误续写，仅是改造前基准。
- A2 / 5adc03b → 5c63551 / `-run 'Test(BehaviorMigration|Prompt)'`、C 通过。复核时恢复 Load 原有的环境覆盖前文件校验。旧 custom/append 没有显式授权拒绝启动。
- A3 / 5c63551 → d7167d0 / `TestModelCapabilitiesExact`、U 通过。审查两域刷新、显式 false 不被补全覆盖，未声明并行、结构化能力仍为未知。
- A4 / d7167d0 → 94bd2fe / `TestFidelityEvent`、归档过滤及 O 通过。新旧 JSON、缺失与 0 对照；本项只定义结构，E 阶段采集。
- G1 / 0d7d2d0 → 9420de1 / C S U O 合入前后 9 包全通过；`TestBehaviorAtIngress`、Fidelity、续写账单和预告救援定向 ×3。二审从 ServeHTTP 到主请求、hostedProbe、ChatMeta 和出站构造，确认四入口与日志解耦、零授权和并发快照边界。D3 维护 `hostedProbe` 返回的真实调用消息与 `toolResultMsg(callID,text)`，D4 复用；E3 的每次传输计时经请求级 Observe 交给 E4 聚合为 A4 的 Fidelity。这里尚未启用各行为门禁，不能部署。
- B1 / c391eae → b558434 / S 初跑 TestContinuationBodyCarriesFloor、TestPseudoStreamOffKeepsCutAsErrorFrame 失败，改为显式授权原增强场景；原断言保留。两例 + TestContinueReaderRequiresGrant ×3、S 合入前后通过。复核浏览器预过滤、五个换段分支、usage 和 Close。
- B2 / b558434 → fb55b00 + 245ed3c / 复核发现 Aggregate 在 length/filter 下仍交付合法 JSON 前缀，`-run TestFidelityToolTerminal` 红测两例，退回补丁。修复后 Fidelity ×3、U 合入前后通过；复核伪流式两种 tool_calls 切片和断流终态，WithToolValidation 在 B5 接入。
- B3 / 245ed3c → a861afd / TestPromptRequiresGrant 先复现无授权补 system，修复后 PromptRequiresGrant、Rescue、ContentBlocked、CustomMode ×3，S 两次通过。审核 HTTP、首帧与同步拒绝出口；旧缓存及变换仅留测试夹具，真实拒绝在两模式均不改写重试。
- B4 / a861afd → a412edb / TestFidelityChatRoles 先复现两域改写；出站保留角色、身份句及工具描述，主动脱敏仍生效，保护开启时隐私元数据拒绝发送。server 初跑 TestChatValidJSONStillForwarded 失败，主代理接线只去入站 BOM，未改断言。反例 ×3、U + server 及集成后 U 通过。无 system / developer 能否被真实上游接受未验证，不代改。
- B5 / a412edb → a45f79f / TestFidelityResponsePaths 先复现 5 项伪流/同步错误，空流、伪流首帧拒绝也会二次生成。改为共享聚合错误出口，断流原换号测试改验同场景 502 且无第二跳；显式预算下限、保活、账单和租约复核，定向 ×3、S 合入前后通过。
- G2 / a45f79f → ec98243 / 恢复时工作树干净，主代理串行。先复现 enhanced/none、none_object 均生成两次。对照 Native 与显式增强 16 项及对象禁令 ×3，逐跳消息、工具参数、正文、终态、回放通过；续写/账单/提示词定向 ×3、S U 合入前后通过。独立二审三条返回路径均用请求副本，不改共享策略。托管入口及正文解析仍待 D 阶段。
- C1 / 866c362 → 3115fe8 / TestFidelityParameters 先复现 13 例，补修增强重发从原 body 重建时的预算别名冲突。参数及重发别名 ×3，U 合入前后、S 的 Fidelity/Continue/Budget/Starved/ChatNarration 通过。复核未知模型透传、已知不支持档位和限额失败，保留独立后台路径。
- C2 / 3115fe8 → 87b7b1e / TestFidelityHistory 14 例 ×3、U 合入前后通过。二审检查跨批 ID、并行反序结果、空段、历史参数、原文不变。只加只读校验，按分工由 G3 接入并隔离旧镜像、回填及删除路径。
- C3 / 87b7b1e → f92c10e / TestFidelityShape、ChatAfterTools 先复现重复图消失、越限仍发出和 11153 改写重试；修复后带 Shape/HasImage 定向 ×3、S U 合入前后通过。查 11153 记忆只剩测试引用，旧 Shape 字节/张数配置超限均返回 413，保留状态键。
- C4 / f92c10e → c3f9389 / TestFidelityTurnOrigin 和 6 个增强换段先复现轮次漂移，修复后来源、缓存、矩阵定向 ×3，U 合入前后及 S 定向通过。主代理复核两处续写来源均用明确 false，真实文本前缀不作内部标记；不改缓存算法。
- C5 / c3f9389 → 09a9a5b / 恢复后补反例发现带 ID 孤儿回执、畸形摘要、在途及已取消记录仍会回放；复用 C2 校验、拒绝无法保持来源的内容，显式 store:false 续链只读。Responses/FidelityResponses/FidelityHistory ×3，独立复核 13 项、S U 合入前后通过。托管权限及回程另属 D 阶段。
- C6 / 09a9a5b → 599dd50 / TestFidelityMessages 先复现 14 个错误放行及出站丢参。保留 system 文本块、真实用户补充、原始思考预算、无签名思考、工具大整数；文档、签名、错误标记等无等价通道时拒绝，不注入说明。定向 28 项 ×3，复核 10 项及 S 合入前后通过。
- G3 / 599dd50 → 8e2bbca / 恢复既有工作树补丁；本轮可用 pi 子进程。两名只读子代理并审，主代理用 TestFidelityHostedRoute 复现 4 例：降级遇 hold 仍检索、探测路由域错误、搜索与出图误开新轮。接线返工后独立复核通过；输入门禁、轮次、超限、路由定向 ×3，S U 合入前后通过。D3/D4 继续用真实 assistant/tool 对替代旧提示，不依赖来源标记充当授权。
- D4 / e7133c1 → bed0483 + d3dd7ca / 主审退回 images.go:imageGenerate，双账号传输错误或 502 仍可能重复出图。TestImageGenerateNoReplay 先红后绿，主审 13 项、S 通过。只改托管出图，独立媒体重试未动。D5/G4 负责报错及声明准入。
- D3 / e7133c1 → fd04ea2 / Hosted、MessagesWebSearch、ResponsesHosted、FidelityHostedRoute 和 S 独立、合入后通过。核对真实 ID、失败配对、批量上限、取消、禁止混用及工具回执角色；G4 统一探测错误返回，不能重放。
- D1 / e7133c1 → bd9ccba / NativeTool 5 项、参数与轮次、U 通过；合入后 Fidelity、托管及 S U 通过。检查数值、嵌套约束、递归及 Kimi 展开上限；路由重编码 G4 复核。
- D2 / e7133c1 → 9de241f / Markup 三路径 45 项、MarkupTerminalVeto、S U 合入前后通过。复核 only stop、无历史授权、正文/残片/拒绝不变。增强候选标记最多缓冲 256 KiB。
- D7 / d3dd7ca → a55dd50 / 复核 reader 禁令、权限交集、被丢弃工具续写仍计入账单；ReaderTool 13 项及 Continue、ToolOnly、Fidelity、S 通过。普通回程约束 G4 核验。
- D6 / e7c02d1 → 4c19bbb / D6 四组、Messages/Anthropic、S 独立与集成 aec29a0 通过。复核 none、并行禁令、版本、真实调用 ID、迟到错误与参数精度；工具块待终态确认后交付。
- D5 / e7c02d1 → b842fde + c1a3a92 / 只读预审及主审退回：工具回执需匹配类型、名称、命名空间，仅思考截断续链需保留真实 assistant，max_uses 上限对齐。D5 八组、Hosted、Responses 与 S 返工及集成 c2bb959 通过；并行回程在 D8 统一校验。
- D8 / 1d4b229 → 50a6920 + 86fd6b8 / 静态预审、主审退回：旧式调用绕过 none、跨 choice 工具拼接。新增 Legacy 和 Choice 先红后绿，NativeReturn 45 项、Flush、S U 独立与集成 8e63a69 通过。流式仅延后工具批次，正文、推理继续增量输出。
- G4 / b21e1fa → a3af61a / 托管请求错误、每跳完整 JSON 与回执尺寸、终答直交、会话及提示词、出图准入、配额租约、精度与推理检查返工。二次退回补足最低搜索回执、迟到 SSE 错误、混合拒绝和冲突终态。独立复核通过，定向 117 项及 S U 合入前后通过，定向 race 77 项通过（排除 fallback）。独立 overlay 12/13，6004 后仍可能切至不支持工具的 b，E2/E5 必须复验；各探测段计量 E3/E4/E6/G5 接线。
- E4 / 4ec992e → bc0fc15 / TestE4 四组、归档与指标、O S 独立复核与合入后通过。核对快照复制、旧 attempts、0 与未知、低基数固定标签、非聊天入口不记；G5 接入真实回调和协议终态。
- E2 / 4ec992e → 1faadf6 / TestE2Candidate、TestE2Catalog 及模型目录、路由与 S 独立和集成 492998f 通过。候选需有明确硬能力证据；原模型未知不拒绝。6004 行为待 E5 使用 candidateAllowed；G5 清理 modelList 中不再需要的静态猜值计算。
- E7 / 370f422 → dc245e4 / 主审与独立预检发现增强断流仍二次生成；首段及后续 EOF、换段 403/500/超时、拒绝与冲突终态反例修复。E7、Continue、ReaderTool、账单及 S 合入前后通过；E1 初次仅交付失败反例，基线更新至 6ee1b44 接续处理。
- E8 / 1fe25b7 → c97ac1a / TestE8Changes 13 项及 U 独立复核与合入后通过。核对增强实际改动、无操作、无授权、失败、准备解析次数，G5 绑定请求级 NoteChange。
- E3 / eb19ce9 → 6218506 + 97ba4ce / 隔离复跑 TestAttempt 10 组及 race、U 合入前后通过。核对 DONE 后仅排空连接、不再计量，异常 usage 不吞终态。原基线 TestChatClientAbortNoPenalty 将预取消误作在途取消，单独取 c15ee44 的该项测试覆盖两种时机；取消定向 race 4 项、S U、proxypool 和 TestOfficialParity 通过。
- E1 复核 / 552fe4b 原 S U 通过；加入 E1-4 工作树新增反例后 `go test -count=1 ./internal/server -run '^TestE1Replay$'` 有 35 项调用 2 次而非 1 次。S/handler:chatRejected、U/sse:StreamHint 与 aggregate 需拒绝不明确的限流码、已有生成证据及冲突终态的重放。未合入重试逻辑。
- E9 复核 / 53e3ecd 的 TestE9TerminalFlushError 加新断言复现终帧写出前可回放；工作树修复叠加 97ba4ce 后 S 与协议定向通过。独立反例：TestE9Undelivered 的同步 Responses 加 `store:true` 并断言写失败后存储为空，S/responses:flushJSON 仍留下可 GET、续链的记录。应只在写成功后归档，失败清理。未合入。
- E9 / 97ba4ce → 387da57 / 接管 E9-3 快照，TestE9Undelivered 先复现同步写失败残留 1 条，改为完整写入或终帧 Flush 成功才归档；交付中取消冲突，失败清理。独立提交快照协议 104 项、定向 race 13 项、S 合入前后通过。本轮无子代理工具，独立工作树串行开发、测试并发，外网隔离。
- E1 / 97ba4ce → 5760024 → 2188e73 / 重现 E1-4 35 项重复出站，精确解析拒收业务码，在错误归一化前保留原始数值；粘帧、损坏分片、拒绝和冲突终态否决重放，断流不触发救援。独立定向 137 项、race 22 项、S U 合入前后通过。明确拒收的 6004 允许重试，切模型能力校验仍归 E5。
- E6 / 2188e73 → bd32017 → 25816f0 / 接通主请求、advisory 重试、长度/救援/被丢弃段、托管探测、搜索/出图副作用和关闭收口；U/timing 段内重复 usage 按 prompt 取末值、completion/credit 累加，U/proxy 只在真实 HTTP 出站边界记工具执行。`TestE6` 6 项、相关 U/S 全包 1630 顶层/2842 含子测试、定向 race 189/507、`TestOfficialParity` 通过；无真实上游。
- E5 / 25816f0 → 16c9212 / 复现 G4 的工具请求 6004 后发给不支持工具的 b；修复后首次保留 429 原文，冷却期零出站。复核显式域点名、裸名映射、能力未知、托管、主动降级、两种顺序与不兼容跳过、账单模型。定向 77 项及 race、S 合入前后通过。无子代理工具，主代理独立工作树串行、二遍复核。
- G5 / 16c9212 → b94c374 → 33fa5e9 / 假 Transport 独立核对普通 1、前拒 0、续写 2（attempts 1、账单 42、可见 32）、托管探测与工具分计、取消与交付失败保留实扣。主代理串行二审，独立反例退回 U/timing:observeData、usage:load，`go test -count=1 ./internal/server ./internal/usage -run '^TestG5(MissingErrorUsage|PartialCreditRollup)$'` 先红后绿，已生成错误计缺失、v4 纯积分桶不混入单价；旧混合桶不能追溯拆分。原基线复现 models_stale_test 并发计数竞态，改原子计数。定向 80 项、独立复验 50 项 ×3（含跨读转义/超限恢复等 3 项 overlay）、S U O 及 race、OfficialParity 合入前后通过；集成 `go test -count=1 -timeout=180s ./...` 34 包通过、2 包无测试。回退前备份 v5 用量文件，旧程序写回会丢失未配对积分字段。未接真实上游。
- F5 / 33fa5e9 → e3093ca / TestF5 确认新文件默认 native，旧开关不授权；临时副本两轮补键、保存、模拟重启（Load）、损坏回退 .bak、双坏拒绝、独立备份逐字节恢复。custom/append 缺授权和环境冲突拒绝，失败保存不改盘。TestF5 与 TestBehaviorMigration 复验 ×2、C 合入前后通过。未替换真实二进制。
- F1 / 33fa5e9 → be0fe7b → 05f13e0 / GET 回显运行策略及请求同源有效授权；复核 native 禁用、授权清空、强制规则冲突、环境托管字段不回写、未知大整数保真。P 首跑 TestConfigSaveKeepsEnvironmentManagedAuthentication 的单函数桩缺依赖，补桩未改断言。定向复验 36 项、P C 合入前后通过。Node 表单操作与 HTTP 测试，未实机浏览器。
- F3 / 33fa5e9 → 748505a → 0eff9fd / 比对 config.example.json 与 12 项授权，核查提示词、托管、断流和回退说明；cmd/server 定向 6 项、C 合入前后通过。文档自检命令随 F4 合入复跑通过（120 项含子测试）。
- F4 / 33fa5e9 → f874bb3 → 692fe0c / 3 协议 × 3 路径 × 8 场景；另测 /messages、权限与额度、n=2、传输失败、状态续链与缓存键、写断及在途热改。初跑按契约区分 EOF/坏工具的显式错误与聚合不完整（真流 error、伪流 EOF 错误），传输中断无可用账号回 503。TestF4 和 race 各 105 项，复验含 ingress/replay 等 ×3 共 330 项，S 合入前后通过。短答 1k/50k/100k 为假上游报告值。
- F2 / 05f13e0 → 5e19048 → bc3ae6c / 保留原 13 列，点行或按钮核对实际模型、出站/重试/续写/探测/工具、终态、变换、可见与账单 token、缺报和积分。复核缺字段、明确零、旧归档、动态转义和无上下文，定向 ×2 共 12 项、P O 合入前后通过。
- G6 返工 / bc3ae6c → 5efa4d5 → e9ced4a / 首轮 race 在 P/models_busy_cache_test 的并行目录计数失败；33fa5e9 副本 `go test -race -count=10 ./internal/panel -run '^TestPanelModelsBusyFailureDoesNotBlockCache$'` 复现，改原子计数后 ×50 通过。C/main 将强制提示词文件缺失误判为首次启动，C/config 接受 null 配置及空白规则；`go test -count=1 ./cmd/server -run '^TestG6StartupRules$'` 先红后绿，现仅配置文件本身缺失才初装，规则缺失、空白及 null 配置拒绝启动。配置定向 ×5 共 140 项、独立 race ×3 共 39 项通过。
- G6 / e9ced4a / 无分派工具，F 阶段主代理串行，独立工作树二遍复核，测试并行。清点四入口、主请求/托管/换段/后台、出站准备、浏览器过滤、三条回程、错误重放与两种协议写回；复核取消、归档、隐私、旧账单、缓存隔离与独立授权。合入前及合入后干净归档 ALL 通过：全仓 34 包通过、2 包无测试，race 6 包，OfficialParity、Go 构建、JS 语法、调度器 4 项、diff 检查通过。定向 377 顶层 / 1091 含子测试，另 4 包 127 项，均无跳过；面板与配置 34 项、文档自检 123 项、示例与授权 12/12。回退检查点 33fa5e9 临时归档叠加 F4/F5 测试，共 120 项通过；回退须配套恢复原配置与规则，隔离 v5 账本，旧检查点无本轮强制规则修复。仅 Node 与 HTTP 夹具，未实测浏览器、真实上游或进程替换，未发布。
