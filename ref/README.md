# ref/ —— 项目参考资料

> 本目录存放 CFAP 项目的原始输入与外部参考资料。
> 设计文档正式版在 `plan/cfap/`（六份 CFAP-00~05，已从原始导出切分落盘）。

## 当前内容

| 文件 | 说明 |
|---|---|
| `input-ChatGPT-开源仓库选型-20261229-1150.md` | 原始导出全文（159KB / 6302 行）：开源仓库选型讨论 + CFAP 六份设计文档（CFAP-00~05）原始版本，2026-12-29 11:50 ChatGPT (gpt-6) 导出。切分来源，勿直接编辑——改设计请改 `plan/cfap/` 正式版 |

## 切分对照

| 原始导出行区间 | 正式落盘 |
|---|--- |
| L628–1480 | `plan/cfap/CFAP-00-项目总体设计与需求规格书-V1.0.md` |
| L1511–2340 | `plan/cfap/CFAP-01-系统架构与技术选型设计-V1.0.md` |
| L2348–3346 | `plan/cfap/CFAP-02-数据模型与任务状态机设计-V1.0.md` |
| L3374–4419 | `plan/cfap/CFAP-03-核心模块与接口集成设计-V1.0.md` |
| L4430–5336 | `plan/cfap/CFAP-04-部署运维安全与故障恢复设计-V1.0.md` |
| L5351–6279 | `plan/cfap/CFAP-05-开发实施与项目验收手册-V1.0.md` |

## OpenMA 上游验证（2026-12-29 青简核实）

- 仓库：https://github.com/openma-ai/open-managed-agents ——**真实存在**
- 许可证：Apache-2.0 ✅
- 活跃度：最近 push 2026-12-23（活跃维护）✅
- 自部署：官方支持 Docker Compose（Node 版：SQLite/Postgres + 本地 FS）+ Cloudflare Workers 两条路线 ✅
- 模型：Anthropic/OpenAI/DeepSeek/OpenRouter + 自定义端点（Model Cards）；Ollama 接入待 P0 实测
- 文档：https://docs.openma.ai（含中文 README）

注意：P0 之前 CFAP 文档中所有 OpenMA 能力均视为「设计假设」，以实测为准（CFAP-05 §P0 为技术闸门）。
