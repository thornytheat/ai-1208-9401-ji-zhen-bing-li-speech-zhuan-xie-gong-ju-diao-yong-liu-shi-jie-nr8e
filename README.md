> 本地环境准备见 [RUNNING.md](RUNNING.md)。当前执行环境不提供 Docker，不要先尝试 `docker compose`。

# triage-order-stream

急诊病历语音转写与临床工具调用流式解析及高危医嘱缓冲裁决服务（Python 3.11 纯标准库）。

## 业务场景

在急诊抢救室语音转写（ASR）与大模型临床辅助工具调用的实时字节流中，中文医学术语、多字节 UTF-8 符号与 `<clinical_tool ...>...</clinical_tool>`、`<dose_alert .../>` 标签会按任意字节边界切分到达。系统提供逐字节增量的 UTF-8 拼接、词法扫描、协议状态机解析、高危药品（肾上腺素、肝素、氯化钾、胰岛素、去甲肾上腺素）全帧缓冲与剂量安全裁决、畸形帧隔离重同步，以及基于 SQLite WAL 的药典版本与幂等医嘱账本。

## 模块结构

- `src/triage_order_stream/audio_chunker/`: 多会话字节切片接入、序号校验、会话与全局内存配额控制
- `src/triage_order_stream/char_stitcher/`: 增量 UTF-8 多字节状态机解码器（含 BOM 处理、非法续字节与代理项检测、精确字节与码点偏移）
- `src/triage_order_stream/order_lexer/`: 增量临床文本与标签词法扫描器（支持引号属性、实体转义与跨片切分）
- `src/triage_order_stream/clinical_fsm/`: 临床流协议状态机（叙事/工具头/工具体/嵌套子标签状态转换、嵌套上限与药典版本绑定）
- `src/triage_order_stream/dose_gate/`: 立即放行与全帧缓冲裁决器（低危观察即刻流式输出，高危药品全帧校验单位换算、给药途径、单次/按体重/累计剂量上限）
- `src/triage_order_stream/quarantine_bay/`: 畸形标签、截断 EOF、注入特征、版本回退帧的局部隔离与流式重同步
- `src/triage_order_stream/ward_ledger/`: SQLite WAL 持久化账本（药典规则版本、乐观锁、版本回退、会话检查点、幂等医嘱落账、分片回执与解析器快照、隔离审计）
- `src/triage_order_stream/stream_probe/`: 任意切分等价验证器（1 字节/随机切分/整包）、吞吐与内存基准测试、多床崩溃续接基准、对抗模糊测试引擎

## 崩溃续接（crash recovery）

服务崩溃后，原会话可从 SQLite 中持久化的检查点与三层解析器快照续收分片，无需重放历史字节：

- 半字符（UTF-8 多字节）、半标签/半属性（词法缓冲）、半条医嘱（状态机在途帧）均按快照精确补齐，裁决结果与原文（字节/码点）偏移和整包输入一致。
- 每个被接受分片的完整裁决响应随快照原子落库；回执丢失后同序号重试拿回**原裁决**且不新增落账（载荷不一致返回 `ERR_SEQ_DIVERGENT_PAYLOAD`）。
- 同片只落了一部分即崩溃：已闭合帧的医嘱幂等保留，未闭合半帧按快照续接，由系统按帧边界裁定可续办部分，既不全退也不漏单。
- 撤销（abort）状态持久化，重启后已撤销会话对迟到/重传分片一律拒绝，绝不再放行医嘱。
- 累计剂量在恢复时一次性载入按药品有界的内存缓存，恢复后裁决零历史扫描；`resume-bench` 验证历史翻倍时首个裁决中位耗时与峰值内存增幅 ≤30%。
- 恢复入口：`TriageStreamEngine.resume_session` / `resume_all_sessions`，或 HTTP `POST /api/v1/sessions/<id>/resume`、`POST /api/v1/sessions/resume-all`。

## 快速运行

### 1. 运行单元测试

```bash
PYTHONPATH=src python3 -m unittest discover -s tests -p "test_*.py" -v
```

### 2. CLI 命令

```bash
PYTHONPATH=src python3 -m triage_order_stream.cli demo
PYTHONPATH=src python3 -m triage_order_stream.cli bench --chunks 2000
PYTHONPATH=src python3 -m triage_order_stream.cli fuzz --cases 40
PYTHONPATH=src python3 -m triage_order_stream.cli resume-bench --beds 8 --orders-per-bed 60
PYTHONPATH=src python3 -m triage_order_stream.cli serve --host 0.0.0.0 --port 8000
```

### 3. Docker Compose 启动 HTTP 服务

```bash
docker compose up -d --build
curl -fsS http://127.0.0.1:18300/healthz
curl -fsS http://127.0.0.1:18300/routes
```

## HTTP 接口

- `GET /healthz`: 健康检查与当前激活药典版本状态
- `GET /routes`: 返回服务注册的全部 API 路由清单
- `POST /api/v1/sessions`: 创建急诊语音转写解析会话并绑定当前药典版本
- `POST /api/v1/sessions/<id>/chunks`: 推送单段或多段原始字节流分片（支持 Base64 或 UTF-8 文本）并返回实时裁决事件
- `GET /api/v1/sessions/<id>/orders`: 查询会话已落账医嘱、隔离记录与检查点状态
- `POST /api/v1/sessions/<id>/resume` / `POST /api/v1/sessions/resume-all`: 崩溃后从持久化检查点与解析器快照恢复单个或全部会话
- `POST /api/v1/formulary/versions`: 发布新药典规则版本（乐观锁校验）或回退历史版本
