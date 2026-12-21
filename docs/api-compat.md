# API 兼容口径

> **口径单源**：三档分级、breaking 定义、`since`（承诺起点）复算公式、嵌套模块边界与 `symbols` `remove` 纪律统一见 [`oekit/matrix-tools/docs/api-lifecycle-guide.md`](https://github.com/oekit/matrix-tools/blob/main/docs/api-lifecycle-guide.md)。

本仓按 oekit 的 api-lifecycle 治理清单管理导出面稳定性：根模块的
`api-lifecycle.yaml` 是声明面，各包 package doc 的 `// 生命周期: <级别>` 标记是
可执行面，`matrix-tools/scripts/api_lifecycle_gate.py` 在 CI 双向核对「清单 ↔
包注释标记 ↔ 生产包集合」三处一致（新增包未登记 / level 与标记不一致 / 标记
缺失或重复 ⇒ 红），并开启 `--check-compat-doc` 核对本文承诺表与清单的
level / since 逐条一致。

## 三档定义

- **Experimental**：可随时改、删、拆，不承诺任何兼容；升级风险自负。适用于
  消费方为零、接口仍在演进，或测试辅助类的包。
- **Stable**：同一 minor 线内只允许 additive（新增导出符号、新增方法且给零值
  默认实现、新增错误值）；跨 minor 需要破坏性变更时，先走降级流程（降为
  Experimental + 公告）再改——降级是承诺的兑现方式，不是违约。
- **Deprecated**：本身仍按 Stable 兼容，但必须给替代符号与迁移路径；删除只
  发生在 minor 版本边界，且 CHANGELOG 必须带 BREAKING 段。

`breaking = 改已有导出符号的签名 / 改可观测语义 / 改默认值 / 删导出符号`。
修 bug（行为向文档已声明的语义收敛）不算 breaking。

## 本仓承诺

| 包 | 级别 | since | 说明 |
|---|---|---|---|
| `conn` | Experimental | v0.18.0 | 连接管理原语（重拨/退避/抖动；v0.18.0 起 Write 对 SetWriteDeadline 失败 fail-closed） |
| `mq` | Experimental | v0.14.0 | 消息队列门面（Publisher/Requester + v2 订阅面；最后 breaking v0.13.0 删 v1 订阅面） |
| `nats` | Experimental | v0.7.12 | NATS 客户端（嵌入式测试友好 + JetStream；最后 breaking v0.7.11 Close(ctx)/RequestJSON 首参） |
| `peercred` | Experimental | v0.5.7 | unix socket 对端凭据身份原语（v0.5.7 首发落地，从未 breaking） |
| `sshx` | Experimental | v0.18.0 | SSH 客户端原语（两段界限拨号/凭据/保活；v0.18.0 起 Retries 零值=不重拨、默认策略移入 DefaultDialPolicy） |
| `streamx` | Experimental | v0.11.1 | 跨协议流式事件抽象（最后 breaking v0.11.0 删 ErrStreamExhausted 别名） |
| `wsutil` | Experimental | v0.14.1 | WebSocket 广播器 + 有界出站管道（最后 breaking v0.14.0 Close(ctx) 仓规对齐） |

`since`（承诺起点）的口径 = **当前级别承诺的起点**：最后一次已公告 breaking 的
**下一发布版**；从未 breaking 的包取首次落地的已发布版本。本仓主线自 v0.5.0
「全新起点」重起（CHANGELOG：历史与旧版本号已全部清空，自本版重新起算；
v0.1.1 系旁支误贴 tag 不在主线版本线上，network#24），主线包首现按 v0.5.0
起算。复算方法：

```sh
sha=$(git log --diff-filter=A --format=%H -- <包目录> | tail -1)
git tag --contains "$sha" --sort=v:refname | grep -E '^v[0-9]+\.[0-9]+\.[0-9]+$' | head -1
```

本仓是**单模块仓**（无嵌套 go.mod 子目录），全部包走顶层 `vX.Y.Z` 版本线。

## 分级依据（可复算）

消费方口径：oekit 工作区内除 network 自身外的全部 git 仓（含
matrix-tools/scripts/cross_org_consumers.json 登记的跨 org 候选），逐仓扫
HEAD 源码里 `github.com/oekit/network` 及其子包的 import（生产 import 与
`_test.go` 分列；`oekit/matrix.go` 的元数据字符串不算 import）；计数单位 =
消费方仓数 + import 文件数。

**实测结果：全部 7 个生产包的生产/测试消费方均为 0 仓。** 按口径书
「生产消费方为零的包默认标 Experimental」，本仓当前全部包为 Experimental，
不承诺兼容；有下游接手时按「消费方计数 + 判据成熟度」两把尺重新定级
（级别变更 ⇒ since 更新为新级别生效的发布版本），各包的历史 breaking
次数与 since 推导见上表与 api-lifecycle.yaml 的逐条 reason。

Stable 承诺（本仓暂无）将覆盖：导出符号的存在性、签名、文档化的可观测
语义。不覆盖：未导出符号、内部实现、日志/错误文案的逐字措辞（除非 godoc
明确将其声明为契约）。

本波无 Deprecated 包，也无已标 `// Deprecated:` 的导出符号；清单的
`symbols` 段为空。

## 维护纪律

- 新增生产包 ⇒ 同步登记 `api-lifecycle.yaml` + 在 package doc 加标记，否则
  CI 的 API Lifecycle job 判红；
- 包定级变更（升/降级）⇒ 同步改清单、包注释标记与本文档（同一 PR）；
- 退役导出符号 ⇒ 源码标 `// Deprecated:` 并在清单 `symbols:` 段登记
  since/remove/reason/replacement，到期未删即门禁红；
- **台账与本文档同 PR 改**：任一包的 `since` / `level` 变更时，本文的承诺表
  必须同 PR 更新（registry#354 的教训）。
