# 系统架构设计（DESIGN）

## 1. 设计目标

急诊抢救室语音转写与临床工具调用混合流具有三个工程难点：

1. **任意字节切分不变性**：网络传输与语音识别分片可能在 UTF-8 汉字中间、XML 标签名中间、属性引号中间或实体转义符中间截断，系统必须保证 1 字节切分、随机切分与整包输入的语义结果一致。
2. **高危医嘱缓冲裁决**：常规生命体征记录可立即流式输出，但高危药品（如肾上腺素、肝素、氯化钾、胰岛素、去甲肾上腺素）在 `</clinical_tool>` 完整闭合且通过剂量、单位、途径、累计上限校验前，不得向临床执行端部分泄漏。
3. **跨模块版本传播与局部隔离**：药典规则在 SQLite WAL 中受乐观锁与版本回退管理；会话创建时绑定版本号，状态机与剂量门限严格校验版本一致性；一旦遇到畸形标签、截断 EOF、注入特征或版本回退，隔离舱仅拦截异常帧并重同步状态机，避免污染后续有效医嘱。

## 2. 分层有向无环图（DAG）

```text
audio_chunker (接入配额/序号)   char_stitcher (增量UTF-8)   order_lexer (增量词法)   ward_ledger (SQLite WAL账本)
                                                                  |                         |
                                                                  v                         |
                                                            clinical_fsm (协议状态机)        |
                                                                  |                         |
                                                                  +-----------+-------------+
                                                                              v
                                                                       dose_gate (缓冲裁决)
                                                                              |
                                                                              v
                                                                    quarantine_bay (局部隔离)
                                                                              |
                                                                              v
                                                                     stream_probe (等价/基准/模糊)
```

顶层编排器 `pipeline.py` 串联各模块，并通过 `cli.py` 与 `server.py` 暴露命令行与 HTTP 接口。各领域子包之间仅通过公开契约（`contracts.py`）和公开服务（`service.py`）协作，不存在循环依赖。

## 3. 跨模块状态与版本传播机制

1. `ward_ledger` 维护单调递增的药典版本表 `formulary_versions`，支持基于 `expected_version_num` 的乐观锁更新和版本回退操作。
2. 创建会话时，`pipeline` 从 `ward_ledger` 读取当前激活 `FormularyVersion`，将其绑定至 `clinical_fsm` 会话状态与 `dose_gate` 裁决上下文，并在 `sessions` 表记录会话绑定版本号。
3. 每帧闭合后，`dose_gate` 校验帧绑定的 `formulary_version_num` 与当前生效规则是否匹配；若已发生规则回退或版本漂移，`dose_gate` 拒绝放行并交由 `quarantine_bay` 隔离。
4. `ward_ledger.commit_order` 再次检查激活版本与 `(session_id, idempotency_key)` 幂等键，防止旧版本写入或重复分片导致的累计剂量重复计算。

## 4. 内存与并发边界

- `audio_chunker` 对单片长度、单会话总字节与全局活跃字节设置硬上限，防止异常长流触发内存膨胀。
- `order_lexer` 对未闭合标签缓冲长度与属性数量设置硬上限；`clinical_fsm` 限制最大嵌套深度与单帧负载大小。
- `ward_ledger` 启用 SQLite WAL 模式、`busy_timeout=5000` 和线程锁保护，支持多线程 HTTP 并发写入。
