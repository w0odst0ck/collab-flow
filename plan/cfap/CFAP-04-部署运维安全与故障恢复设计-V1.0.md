
# CollabFlow Agent Platform（CFAP）
## 部署运维、安全与故障恢复设计 V1.0

| 项目属性 | 内容 |
|---|---|
| 项目名称 | CollabFlow Agent Platform |
| 文档编号 | CFAP-04 |
| 文档版本 | V1.0 |
| 文档类型 | 部署运维、安全与故障恢复设计 |
| 上位文档 | CFAP-00、CFAP-01、CFAP-02、CFAP-03 |
| 部署环境 | Linux |
| 容器管理 | Docker Compose |
| 业务数据库 | PostgreSQL |
| Agent Runtime | OpenMA（以 P0 验证结果为准） |
| 本地模型 | Ollama |

---

# 第一章 部署总体设计

## 1.1 部署目标

建立一套可独立部署、持续运行、可维护、可恢复的自托管 Agent 执行平台。

部署系统必须满足：

1. 服务可以独立启动和停止。
2. 服务异常后可以自动重启。
3. 数据库具备持久化能力。
4. 执行任务不会因服务重启而丢失。
5. Dispatcher 可以自动恢复调度。
6. OpenMA 可以独立部署和升级。
7. 模型服务可以独立管理。
8. 关键数据可以备份和恢复。
9. 敏感配置与代码分离。
10. 所有重要操作可以审计。

## 1.2 部署架构

首期采用单机 Docker Compose 部署。

```text
                 User / CLI
                     |
                     v
               CFAP API
                     |
           +---------+---------+
           |                   |
           v                   v
       Flow Core           PostgreSQL
           |                   |
           v                   |
      Dispatcher -------------+
           |
           v
      CFAP Adapter
           |
           v
      OpenMA Runtime
           |
      +----+----+
      |         |
      v         v
   Ollama    Sandbox

OpenMA Events
      |
      v
 Event Worker
      |
      v
 PostgreSQL
```

## 1.3 服务部署清单

| 服务 | 容器 | 是否必须 |
|---|---|---|
| CFAP API | cfap-api | 是 |
| Dispatcher | cfap-dispatcher | 是 |
| Event Worker | cfap-event-worker | 是 |
| PostgreSQL | cfap-postgres | 是 |
| OpenMA Runtime | openma-runtime | 是，P0 验证通过后 |
| Ollama | ollama | 按需 |
| Sandbox | Docker 管理的隔离执行环境 | 按需 |
| 日志采集 | 可选 | 后续扩展 |

CFAP API、Dispatcher 和 Event Worker 可以共用代码仓库，但应作为独立进程运行。

---

# 第二章 主机与资源规划

## 2.1 最小部署环境

建议最低配置：

| 资源 | 建议 |
|---|---|
| 操作系统 | Ubuntu Server LTS 或其他受支持 Linux |
| CPU | 4 核及以上 |
| 内存 | 8GB 及以上 |
| 系统盘 | 40GB 及以上 |
| 数据盘 | 根据工作区和产物容量规划 |
| 网络 | 稳定局域网或互联网连接 |
| 容器 | Docker Engine + Compose Plugin |

如果部署本地大模型，需要单独考虑 GPU、显存和模型磁盘空间。

上述配置仅为初始部署建议，最终资源要求必须根据 OpenMA、Ollama 和 Sandbox 的实际负载测试确定。

## 2.2 资源隔离

建议对服务设置资源限制。

| 服务 | CPU | 内存 |
|---|---|---|
| CFAP API | 限制 | 限制 |
| Dispatcher | 限制 | 限制 |
| Event Worker | 限制 | 限制 |
| PostgreSQL | 预留资源 | 预留资源 |
| OpenMA | 按 Agent 并发配置 | 按执行负载配置 |
| Ollama | 根据模型配置 | 根据模型配置 |

不得让 Agent 执行任务无限占用主机资源。

## 2.3 磁盘规划

数据目录建议分离：

```text
/opt/cfap/
├── app/
├── config/
├── data/
│   ├── postgres/
│   ├── openma/
│   ├── workspaces/
│   ├── artifacts/
│   ├── logs/
│   └── backups/
└── scripts/
```

生产部署不得将关键数据只保存在容器可写层。

---

# 第三章 Docker Compose 部署设计

## 3.1 部署文件

建议目录：

```text
deploy/
├── compose.yaml
├── compose.override.yaml
├── .env.example
├── docker/
│   ├── cfap-api.Dockerfile
│   ├── cfap-worker.Dockerfile
│   └── scripts/
└── scripts/
    ├── install.sh
    ├── start.sh
    ├── stop.sh
    ├── backup.sh
    ├── restore.sh
    └── health-check.sh
```

## 3.2 Compose 服务定义原则

正式 Compose 文件至少需要：

- 独立服务定义。
- 明确的镜像版本。
- 持久化卷。
- 健康检查。
- 服务依赖。
- 网络隔离。
- 自动重启策略。
- 环境变量配置。

不得直接使用不可控的 `latest` 标签作为正式生产版本。

## 3.3 服务启动顺序

```text
启动 PostgreSQL
       |
       v
等待数据库健康
       |
       v
执行数据库迁移
       |
       v
启动 OpenMA Runtime
       |
       v
验证 Runtime 健康
       |
       v
启动 CFAP API
       |
       v
启动 Event Worker
       |
       v
启动 Dispatcher
       |
       v
系统就绪
```

Dispatcher 必须在数据库和 Runtime 状态符合启动条件后才开始领取任务。

## 3.4 服务停止顺序

```text
停止 Dispatcher 领取新任务
       |
       v
等待正在提交的请求结束
       |
       v
保存执行关联信息
       |
       v
停止 Event Worker 消费
       |
       v
停止 CFAP API
       |
       v
停止 OpenMA
       |
       v
停止 PostgreSQL
```

停止操作应设置优雅退出时间。

超出等待时间后，不能简单认为运行中的 Agent 已经成功取消。

---

# 第四章 环境配置与密钥管理

## 4.1 配置分类

配置分为四类：

| 类型 | 示例 |
|---|---|
| 基础配置 | 服务端口、运行环境 |
| 数据库配置 | PostgreSQL 地址、数据库名 |
| Runtime 配置 | OpenMA 地址、连接参数 |
| 模型配置 | Ollama 地址、模型端点 |
| 敏感配置 | API Key、数据库密码、访问令牌 |

## 4.2 环境变量

建议配置：

```dotenv
CFAP_ENV=production
CFAP_LOG_LEVEL=INFO

CFAP_DATABASE_URL=

CFAP_API_HOST=0.0.0.0
CFAP_API_PORT=8000

OPENMA_BASE_URL=
OPENMA_API_KEY=

OLLAMA_BASE_URL=

CFAP_DEFAULT_CURRENCY=USD

CFAP_DISPATCHER_ENABLED=true
CFAP_MAX_CONCURRENCY=3
CFAP_LEASE_TTL=60
CFAP_HEARTBEAT_INTERVAL=15
```

实际密钥不得提交到 Git 仓库。

## 4.3 密钥管理要求

- API Key 不写入日志。
- 数据库密码不写入源代码。
- 密钥文件限制读取权限。
- 不同环境使用不同密钥。
- 支持密钥轮换。
- 失效密钥可以撤销。
- 容器环境变量中避免传递不必要的敏感信息。

首期可以使用受权限保护的环境文件或 Docker Secrets（根据部署环境支持情况选择）。

---

# 第五章 网络与访问控制

## 5.1 网络划分

建议使用独立 Docker 网络：

| 网络 | 用途 |
|---|---|
| cfap-internal | CFAP 内部通信 |
| runtime-internal | OpenMA 与执行环境通信 |
| outbound | 需要访问外部模型服务的组件 |

PostgreSQL 不应直接暴露给公网。

## 5.2 端口管理

对外开放的端口应尽可能少。

| 服务 | 访问范围 |
|---|---|
| CFAP API | 按管理入口需要开放 |
| PostgreSQL | 仅内部网络 |
| OpenMA | 仅内部网络或受控管理网络 |
| Ollama | 仅可信内部网络 |
| Sandbox | 不直接暴露管理端口 |

## 5.3 网络访问策略

Agent 执行环境默认采用最小权限。

按任务需要控制：

- 外部网络访问。
- 文件系统访问。
- 主机目录挂载。
- 内部服务访问。
- 数据库访问。
- 模型 API 访问。

不能因为 Agent 需要调用模型，就默认允许它访问全部内网服务。

---

# 第六章 Agent 执行安全

## 6.1 Sandbox 隔离

所有不可信代码执行必须进入隔离环境。

建议限制：

- CPU。
- 内存。
- 执行时长。
- 进程数量。
- 文件系统权限。
- 网络访问。
- 容器权限。
- 可挂载目录。

默认禁止：

- privileged 容器。
- Docker Socket 暴露给 Agent。
- 主机根目录挂载。
- 宿主机敏感目录写入。
- 未经授权的内部网络访问。

## 6.2 文件系统权限

每个 Task 使用独立工作区。

```text
workspaces/
├── task-001/
│   ├── input/
│   ├── workspace/
│   └── output/
├── task-002/
│   ├── input/
│   ├── workspace/
│   └── output/
```

任务之间默认不能互相访问工作区。

## 6.3 工具权限

工具调用应具备权限等级：

| 等级 | 说明 |
|---|---|
| L0 | 只读 |
| L1 | 普通文件操作 |
| L2 | 受控命令执行 |
| L3 | 外部网络访问 |
| L4 | 高风险系统操作 |

高风险工具必须经过审批或明确的策略授权。

## 6.4 审计要求

至少记录：

- 操作者。
- Task ID。
- Execution ID。
- 工具名称。
- 操作类型。
- 执行结果。
- 时间。
- 权限等级。

日志应避免记录明文密钥、访问令牌和不必要的个人敏感信息。

---

# 第七章 日志与监控

## 7.1 日志分类

| 日志 | 内容 |
|---|---|
| API 日志 | 请求、响应、耗时 |
| Task 日志 | 任务状态变化 |
| Dispatcher 日志 | 认领、租约、分发 |
| Runtime 日志 | Agent 执行 |
| Event 日志 | 事件接收与处理 |
| Model 日志 | 模型调用与错误 |
| Cost 日志 | 用量和成本落账 |
| Security 日志 | 权限和安全事件 |

## 7.2 日志字段

所有关键日志尽量统一包含：

```json
{
  "timestamp": "2026-12-29T10:00:00Z",
  "level": "INFO",
  "service": "cfap-dispatcher",
  "request_id": "uuid",
  "task_id": "uuid",
  "execution_id": "uuid",
  "event": "execution_submitted",
  "message": "execution submitted"
}
```

没有关联对象的日志可以省略对应 ID。

## 7.3 监控指标

### 服务指标

- API 请求数量。
- API 错误率。
- API 响应时间。
- 服务运行状态。
- 数据库连接状态。

### 调度指标

- 待执行任务数。
- 正在执行任务数。
- 租约过期数量。
- 调度失败数量。
- 重试数量。
- 任务排队时间。

### Runtime 指标

- Agent 执行数量。
- Agent 执行成功率。
- 执行失败率。
- 平均执行时间。
- Session 数量。
- Runtime 不可用时间。

### 成本指标

- 每日模型成本。
- 每周模型成本。
- 单任务成本。
- 单模型成本。
- 预算超限次数。
- 用量数据缺失次数。

## 7.4 告警

至少建立以下告警：

- PostgreSQL 不可用。
- OpenMA 不可用。
- Ollama 不可用。
- Dispatcher 停止。
- Event Worker 停止。
- 大量租约过期。
- 任务长时间卡住。
- 成本数据落账失败。
- 磁盘空间不足。
- 备份失败。

首期可以使用日志告警和健康检查脚本，后续再引入 Prometheus、Grafana 等监控系统。

---

# 第八章 备份与数据恢复

## 8.1 备份对象

必须备份：

| 对象 | 是否必须 |
|---|---|
| CFAP PostgreSQL | 是 |
| OpenMA 原生持久化数据 | 是 |
| 模型和系统配置 | 是 |
| Agent 工作区 | 根据业务保留要求 |
| 执行产物 | 是 |
| 定价配置 | 是 |
| API Key 和密钥材料 | 需要安全备份 |
| 日志 | 按保留策略 |

## 8.2 备份策略

初始建议：

| 类型 | 频率 |
|---|---|
| PostgreSQL 全量备份 | 每日 |
| PostgreSQL 增量或 WAL 归档 | 按恢复目标配置 |
| OpenMA 数据备份 | 每日或按上游存储方案 |
| 执行产物备份 | 每日或按重要性 |
| 配置备份 | 每次变更后 |

备份应保存到独立于主数据盘的位置。

至少保留一份异机或离线副本。

## 8.3 PostgreSQL 恢复

恢复流程：

1. 停止 CFAP 服务。
2. 确认数据库恢复点。
3. 恢复 PostgreSQL 备份。
4. 如配置了 WAL 归档，执行时间点恢复。
5. 检查表结构和数据完整性。
6. 检查任务与执行关联。
7. 检查成本账本。
8. 启动 API。
9. 启动 Event Worker。
10. 启动 Dispatcher。
11. 执行任务对账。

## 8.4 备份验收

备份成功不等于恢复成功。

必须定期在独立测试环境进行恢复演练。

验收内容：

- 数据库可以正常启动。
- 任务数据完整。
- Execution 关联正确。
- Session 映射可查询。
- 成本账本完整。
- 执行产物可以读取。
- 恢复后任务可以继续管理。

---

# 第九章 故障恢复设计

## 9.1 故障分类

| 故障 | 处理原则 |
|---|---|
| CFAP API 停止 | 自动重启 |
| Dispatcher 停止 | 租约到期后重新对账 |
| Event Worker 停止 | 从未处理事件继续消费 |
| PostgreSQL 停止 | 停止新任务认领，恢复数据库 |
| OpenMA 停止 | 暂停新执行，查询已有执行状态 |
| Ollama 停止 | 暂停本地模型调用 |
| 主机重启 | 全部服务恢复后执行任务对账 |
| 文件系统损坏 | 恢复文件备份并校验产物 |

## 9.2 Dispatcher 故障恢复

Dispatcher 重启后：

1. 读取数据库中的未完成任务。
2. 检查历史 Lease。
3. 检查未完成 Execution。
4. 查询 OpenMA 对应执行状态。
5. 判断是否仍在运行。
6. 判断是否需要恢复或重新提交。
7. 更新 Flow 状态。
8. 恢复调度。

禁止仅根据任务状态判断 Runtime 是否仍在执行。

## 9.3 OpenMA 故障恢复

OpenMA 恢复后：

1. 检查 Runtime 健康状态。
2. 查询未完成 Execution。
3. 查询对应 Session。
4. 获取可用事件。
5. 同步最新状态。
6. 对账模型用量。
7. 判断是否允许继续执行。
8. 无法恢复的任务进入明确失败或人工处理流程。

## 9.4 Event Worker 故障恢复

Event Worker 重启后：

1. 查询未处理事件。
2. 检查事件处理状态。
3. 从持久化事件表继续消费。
4. 执行幂等校验。
5. 更新执行状态。
6. 处理失败事件进入重试。
7. 必要时从 OpenMA 重新拉取事件。

## 9.5 状态不一致恢复

可能出现：

- Flow 显示 running，但 OpenMA 已完成。
- Flow 显示 queued，但 OpenMA 已经启动。
- Flow 显示 failed，但 OpenMA 仍在运行。
- OpenMA 已完成，但成本数据尚未落账。

统一处理原则：

**OpenMA 负责提供运行时事实，Flow 负责最终业务状态。**

对账程序不能直接覆盖所有状态。

必须经过状态机和冲突处理规则。

---

# 第十章 恢复能力边界

## 10.1 必须区分的四种恢复

| 恢复类型 | 含义 |
|---|---|
| 服务恢复 | 服务进程重新启动 |
| 数据恢复 | 数据库和文件恢复 |
| Session 恢复 | 恢复运行时支持的 Session |
| 执行现场恢复 | 继续原执行过程中的上下文和状态 |

这四种能力不等价。

## 10.2 不允许作出的假设

不得假设：

- 数据库恢复后 Agent 一定能够继续运行。
- Session 存在就意味着执行现场完整。
- OpenMA 支持恢复就意味着所有工具状态都能恢复。
- Docker 容器重启后进程内存自动恢复。
- 工作区文件存在就意味着执行状态完整。
- 模型调用记录完整就意味着 Agent 可以从原位置继续执行。

## 10.3 恢复能力验收

P0 阶段必须验证：

1. OpenMA Session 是否持久化。
2. 服务重启后 Session 是否可查询。
3. 执行进程中断后能否继续。
4. 工具调用中断后如何处理。
5. 工作区是否保留。
6. 事件是否可以重新获取。
7. 模型用量是否可以补查。
8. 不支持恢复时是否能安全创建新 Execution。

如果原执行现场不可恢复，必须明确标记为 interrupted 或 failed，并由策略决定重试。

---

# 第十一章 版本升级与回滚

## 11.1 版本管理

所有组件使用明确版本号：

- CFAP。
- OpenMA。
- PostgreSQL。
- Ollama。
- Python 运行环境。
- Docker 镜像。

记录版本组合，避免升级单个组件后发生兼容问题。

## 11.2 升级流程

```text
确认升级版本
      |
      v
备份数据库
      |
      v
备份配置和文件
      |
      v
停止 Dispatcher
      |
      v
执行数据库迁移
      |
      v
升级应用服务
      |
      v
健康检查
      |
      v
执行集成测试
      |
      v
恢复 Dispatcher
      |
      v
升级完成
```

## 11.3 回滚原则

- 应用版本应支持回滚。
- 数据库迁移必须评估向后兼容性。
- 破坏性数据库变更必须有独立恢复方案。
- OpenMA 升级必须单独验证。
- 不得在未备份的情况下执行高风险升级。

---

# 第十二章 运维管理命令

建议提供统一运维 CLI：

```bash
cfap status
cfap health
cfap start
cfap stop
cfap restart
cfap backup
cfap restore
cfap task list
cfap task inspect <task_id>
cfap execution inspect <execution_id>
cfap execution reconcile <execution_id>
cfap cost report
cfap runtime health
```

命令要求：

- 输出明确。
- 返回标准退出码。
- 关键操作记录审计。
- 危险操作需要二次确认。
- 不允许绕过业务状态机直接修改数据库。

---

# 第十三章 安全验收清单

## 13.1 基础安全

- [ ] API 具备认证机制。
- [ ] 敏感配置不进入 Git。
- [ ] 密钥文件权限正确。
- [ ] 数据库不暴露公网。
- [ ] OpenMA 管理接口受到保护。
- [ ] Ollama 服务仅允许可信网络访问。

## 13.2 Agent 安全

- [ ] 不可信代码使用 Sandbox。
- [ ] 容器不使用默认 privileged 权限。
- [ ] Agent 不可直接访问 Docker Socket。
- [ ] 工作区按任务隔离。
- [ ] 网络访问受控。
- [ ] 工具调用具备权限控制。
- [ ] 高风险操作能够审核。
- [ ] 敏感信息不会进入普通日志。

## 13.3 审计安全

- [ ] 任务创建可追踪。
- [ ] 执行提交可追踪。
- [ ] 工具调用可追踪。
- [ ] 模型调用可追踪。
- [ ] 审批操作可追踪。
- [ ] 成本修改可追踪。
- [ ] 密钥轮换有记录。

---

# 第十四章 部署验收清单

## 14.1 首次安装

- [ ] Linux 环境符合要求。
- [ ] Docker 安装完成。
- [ ] Docker Compose 可用。
- [ ] 配置文件生成。
- [ ] 密钥配置完成。
- [ ] 数据目录创建。
- [ ] PostgreSQL 启动。
- [ ] OpenMA 启动。
- [ ] CFAP API 启动。
- [ ] Dispatcher 启动。
- [ ] Event Worker 启动。

## 14.2 日常运维

- [ ] 服务状态可查询。
- [ ] 健康检查正常。
- [ ] 日志可查询。
- [ ] 任务积压可监控。
- [ ] 成本报表正常。
- [ ] 磁盘空间可监控。
- [ ] 服务异常可以自动重启。

## 14.3 故障恢复

- [ ] Dispatcher 重启测试。
- [ ] Event Worker 重启测试。
- [ ] PostgreSQL 恢复测试。
- [ ] OpenMA 恢复测试。
- [ ] Ollama 恢复测试。
- [ ] 主机重启测试。
- [ ] 备份恢复测试。
- [ ] 任务状态对账测试。
- [ ] 成本数据对账测试。

---

# 第十五章 项目运维交付物

最终需要交付：

| 交付物 | 内容 |
|---|---|
| Docker Compose | 完整服务部署配置 |
| 环境变量模板 | `.env.example` |
| 安装脚本 | install.sh |
| 启停脚本 | start.sh / stop.sh |
| 健康检查脚本 | health-check.sh |
| 备份脚本 | backup.sh |
| 恢复脚本 | restore.sh |
| 日志配置 | 统一日志格式 |
| 安全配置 | 网络、权限和 Sandbox |
| 运维手册 | 日常操作说明 |
| 故障处理手册 | 常见故障处理流程 |
| 恢复演练报告 | 数据和任务恢复测试记录 |

---

# 第十六章 后续文档衔接

本文件确定 CFAP 的部署、运维、安全、备份和恢复规范。

最后一份文档：

**CFAP-05《开发实施与项目验收手册 V1.0》**

将统一前五份设计文档，形成可执行的开发实施计划，包括：

- P0 OpenMA 技术验证。
- P1 Flow 控制平面改造。
- P2 Runtime 集成。
- P3 模型与执行器扩展。
- P4 可靠性和治理。
- P5 系统集成与上线。
- 每阶段开发任务。
- 每阶段验收清单。
- 自动化测试要求。
- 最终上线标准。
- 项目交付物。

---

**文档结束**

**CFAP-04 V1.0：建立完整的部署、运维、安全、备份和故障恢复机制，确保平台从开发环境走向长期稳定运行。**
