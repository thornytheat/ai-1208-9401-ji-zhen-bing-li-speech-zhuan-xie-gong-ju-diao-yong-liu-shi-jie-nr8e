# 临床流协议与接口规范（SPEC）

## 1. 混合流格式定义

输入字节流为 UTF-8 编码的临床转写文本，内嵌以下结构化标签：

1. **临床工具调用标签** `<clinical_tool name="<tool_name>" order_id="<id>" [priority="routine|urgent|stat"]>...</clinical_tool>`
   - 支持的低危观察工具：`vitals_note`、`triage_memo`、`symptom_log`
   - 支持的高危医嘱工具：`medication_order`、`infusion_order`
   - 负载体支持 JSON 对象或嵌套 `<param key="...">...</param>` 子标签
2. **剂量提示自闭合标签** `<dose_alert drug="<drug>" severity="info|warn|critical" [message="..."] />`
3. **转义实体**：支持 `&lt;`、`&gt;`、`&amp;`、`&quot;`、`&apos;`

## 2. 增量 UTF-8 解码规则

- 仅在流字节偏移为 0 时剥离 UTF-8 BOM（`0xEF 0xBB 0xBF`）；流中间出现的 `U+FEFF` 按普通字符保留。
- 拒绝过长编码（overlong）、UTF-16 代理区码点（`U+D800..U+DFFF`）、超过 `U+10FFFF` 的码点及孤立续字节（`0x80..0xBF`）。
- 遇到非法字节序列或 EOF 截断多字节序列时，输出替换字符 `U+FFFD` 并记录带精确字节偏移与码点偏移的解码告警。

## 3. 高危药品裁决规范

对配置在当前激活药典中的高危药品，系统执行以下约束：

- **全帧缓冲**：标签未闭合前只保持缓冲态，不向调用方吐出部分医嘱。
- **单位归一化**：质量单位统一换算为 `mg`（支持 `mcg`/`ug`/`g`），国际单位统一为 `u`（支持 `iu`/`units`），电解质统一为 `mmol`（支持 `meq` 对一价钾离子等效换算）。
- **剂量合法性**：拒绝负数、零值、非数值（`NaN`/`Inf`）及超限单次剂量、按体重上限剂量、会话累计剂量。
- **给药途径检查**：严格阻断药典 `forbidden_routes`（如氯化钾禁止 `iv_push`/`iv_bolus`）。

## 4. 错误码与隔离处置

| 错误码 | 含义 | 处理策略 |
| --- | --- | --- |
| `ERR_CHUNK_BUDGET` | 分片/会话/全局字节超限 | 拒绝当前分片并保持配额不变 |
| `ERR_SEQ_DUPLICATE` | 重复分片序号 | 幂等忽略，不重复入流 |
| `ERR_SEQ_OUT_OF_ORDER` | 乱序分片序号 | 拒绝乱序分片并返回期望序号 |
| `ERR_UTF8_INVALID` | 非法 UTF-8 字节或截断 | 替换并记录偏移告警 |
| `ERR_LEX_MALFORMED` | 未闭合引号/非法标签/缓冲溢出 | 隔离当前片段并重同步 |
| `ERR_FSM_NESTING` | 嵌套深度超过上限 | 隔离当前帧并恢复叙事态 |
| `ERR_FSM_TRUNCATED_EOF` | EOF 时标签未闭合 | 隔离未完整帧 |
| `ERR_DOSE_EXCEEDED` | 单次/体重/累计剂量超限 | 阻断并写入隔离舱 |
| `ERR_ROUTE_FORBIDDEN` | 禁用给药途径 | 阻断并写入隔离舱 |
| `ERR_INJECTION_DETECTED` | 属性/负载注入或旁路标记 | 阻断并写入隔离舱 |
| `ERR_STALE_FORMULARY` | 药典版本过期或已回退 | 阻断提交并要求重建/刷新 |
| `ERR_VERSION_CONFLICT` | 药典乐观锁版本冲突 | 拒绝更新并返回当前版本号 |

## 5. HTTP API 规范

- `GET /healthz` -> `200 OK`：`{"status": "ok", "active_formulary_version": <int>, ...}`
- `GET /routes` -> `200 OK`：`{"routes": [...]}`
- `POST /api/v1/sessions` -> `201 Created`：请求体 `{"session_id": "...", "ward_bed": "...", "patient_weight_kg": 70.0}`
- `POST /api/v1/sessions/<id>/chunks` -> `200 OK`：请求体 `{"seq": 0, "payload_b64": "...", "is_eof": false}`（亦支持 `payload_text`）
- `GET /api/v1/sessions/<id>/orders` -> `200 OK`：返回会话状态、已提交医嘱列表、隔离列表与累计剂量
- `POST /api/v1/sessions/<id>/abort` -> `200 OK`：撤销会话，待决帧隔离且状态持久化为 `CANCELLED`
- `POST /api/v1/sessions/<id>/resume` -> `200 OK` / `404`：从 SQLite 检查点与解析器快照恢复崩溃会话
- `POST /api/v1/sessions/resume-all` -> `200 OK`：进程重启后批量恢复全部持久化会话
- `POST /api/v1/formulary/versions` -> `201 Created` / `409 Conflict`：支持新建版本（`action="publish"`）或回退版本（`action="rollback"`）

## 6. 崩溃续接与幂等裁决规范

- **解析器快照**：每处理完一个被接受的分片，UTF-8 解码器（含半字符 `pending` 字节）、词法扫描器（含半标签/半属性/实体缓冲）与协议状态机（含半开工具帧、嵌套栈、`frame_seq`）的完整状态随分片回执原子写入 SQLite。恢复后逐字节续接的帧裁决、码点/字节偏移与整包输入严格一致。
- **分片回执与重试**：`chunk_receipts` 以 `(session_id, seq)` 为主键保存原始载荷摘要、完整裁决响应与解析器快照。回执丢失后的同序号重试直接返回原裁决（`idempotent_replay=true`），不重复落账、不重复累计剂量；同序号但载荷摘要不一致时返回 `ERR_SEQ_DIVERGENT_PAYLOAD`，保留原裁决且不新增任何落账。
- **部分片分水岭**：崩溃只可能发生在分片之间（分片内帧在同一处理周期内完成）。已闭合帧的医嘱已凭 `(session_id, idempotency_key)` 幂等落账并保留；未闭合的半帧由状态机快照续接，既不全量回退已齐医嘱，也不漏掉在途医嘱。
- **撤销持久化**：`abort` 将会话状态持久化为 `CANCELLED`。重启恢复后该会话仍为撤销态，任何迟到或重传分片一律拒绝（`ERR_SESSION_CLOSED` / 重复忽略），已撤销会话绝不再放行医嘱。
- **恢复性能边界**：累计剂量在恢复时通过单条 `GROUP BY` 查询载入有界内存缓存（键为药品种类而非医嘱条数），恢复后的裁决不再扫描历史医嘱；多床并发续接、历史医嘱翻倍时，首个裁决中位耗时与峰值内存增幅控制在 30% 预算内（见 `resume-bench`）。
