-- =============================================================================
-- CFAP P1 初始化 DDL —— CFAP-02《数据模型与任务状态机设计 V1.0》§3 全部核心表
--
-- 用途：首次建库用（001）。cfap/migrate.py 会记录已应用文件并默认跳过，
--       不会重复执行本文件（避免对线上表重复 CREATE INDEX / CREATE OR REPLACE FUNCTION 持锁）。
-- 后续变更：新建编号迁移文件（002_xxx.sql ...），**不要修改已记录的 001**；
--       migrate.py 会记录文件内容校验和（SHA-256），内容漂移会报错（除非 --force）。
-- 只做 CREATE / ALTER 加列等增量操作，不含 DROP TABLE / DROP DATABASE。
-- 时间字段统一 TIMESTAMPTZ（UTC），金额字段统一 NUMERIC。
-- 状态字段统一 VARCHAR + CHECK（不使用 PG enum，便于迁移）。
-- =============================================================================

-- -----------------------------------------------------------------------------
-- 3.3 agents / 3.5 models / 3.6 executors
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS models (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    name            VARCHAR(128) NOT NULL,
    provider        VARCHAR(64),
    model_name      VARCHAR(128),
    endpoint        TEXT,
    credential_ref  VARCHAR(255),
    input_price     NUMERIC(18, 8),
    output_price    NUMERIC(18, 8),
    currency        VARCHAR(8),
    context_limit   INTEGER,
    enabled         BOOLEAN NOT NULL DEFAULT TRUE,
    config          JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT models_input_price_nonneg CHECK (input_price IS NULL OR input_price >= 0),
    CONSTRAINT models_output_price_nonneg CHECK (output_price IS NULL OR output_price >= 0),
    CONSTRAINT models_context_limit_pos CHECK (context_limit IS NULL OR context_limit > 0),
    CONSTRAINT models_name_nonempty CHECK (length(name) > 0)
);

CREATE TABLE IF NOT EXISTS agents (
    id                UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    name              VARCHAR(128) NOT NULL,
    agent_type        VARCHAR(64),
    runtime_type      VARCHAR(32),
    runtime_agent_id  VARCHAR(255),
    default_model_id  UUID REFERENCES models(id),
    system_prompt     TEXT,
    tool_config       JSONB NOT NULL DEFAULT '{}'::jsonb,
    sandbox_config    JSONB NOT NULL DEFAULT '{}'::jsonb,
    enabled           BOOLEAN NOT NULL DEFAULT TRUE,
    created_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT agents_name_nonempty CHECK (length(name) > 0)
);

CREATE TABLE IF NOT EXISTS executors (
    id               UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    name             VARCHAR(128) NOT NULL,
    executor_type    VARCHAR(64) NOT NULL,
    runtime_type     VARCHAR(32),
    config           JSONB NOT NULL DEFAULT '{}'::jsonb,
    enabled          BOOLEAN NOT NULL DEFAULT TRUE,
    max_concurrency  INTEGER,
    timeout_seconds  INTEGER,
    created_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT executors_name_nonempty CHECK (length(name) > 0),
    CONSTRAINT executors_type_nonempty CHECK (length(executor_type) > 0),
    CONSTRAINT executors_max_concurrency_pos CHECK (max_concurrency IS NULL OR max_concurrency > 0),
    CONSTRAINT executors_timeout_pos CHECK (timeout_seconds IS NULL OR timeout_seconds > 0)
);

-- -----------------------------------------------------------------------------
-- 3.1 tasks：任务主表
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS tasks (
    id               UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    task_code        VARCHAR(64) NOT NULL UNIQUE,
    title            VARCHAR(255) NOT NULL,
    description      TEXT,
    task_type        VARCHAR(64) NOT NULL DEFAULT 'general',
    status           VARCHAR(32) NOT NULL DEFAULT 'draft',
    priority         INTEGER NOT NULL DEFAULT 0,
    agent_id         UUID NOT NULL REFERENCES agents(id),
    model_id         UUID REFERENCES models(id),
    executor_id      UUID NOT NULL REFERENCES executors(id),
    budget_limit     NUMERIC(18, 8),
    actual_cost      NUMERIC(18, 8) NOT NULL DEFAULT 0,
    max_retries      INTEGER NOT NULL DEFAULT 3,
    retry_count      INTEGER NOT NULL DEFAULT 0,
    timeout_seconds  INTEGER,
    approval_policy  JSONB NOT NULL DEFAULT '{}'::jsonb,
    execution_config JSONB NOT NULL DEFAULT '{}'::jsonb,
    metadata         JSONB NOT NULL DEFAULT '{}'::jsonb,
    request_id       VARCHAR(128),
    created_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    started_at       TIMESTAMPTZ,
    completed_at     TIMESTAMPTZ,
    CONSTRAINT tasks_status_check CHECK (status IN (
        'draft', 'pending_review', 'queued', 'dispatching', 'running',
        'awaiting_approval', 'retry_waiting', 'completed', 'accepted',
        'rejected', 'failed', 'cancelled')),
    CONSTRAINT tasks_title_nonempty CHECK (length(title) > 0),
    CONSTRAINT tasks_budget_nonneg CHECK (budget_limit IS NULL OR budget_limit >= 0),
    CONSTRAINT tasks_actual_cost_nonneg CHECK (actual_cost >= 0),
    CONSTRAINT tasks_max_retries_nonneg CHECK (max_retries >= 0),
    CONSTRAINT tasks_retry_count_nonneg CHECK (retry_count >= 0),
    CONSTRAINT tasks_retry_count_within_max CHECK (retry_count <= max_retries),
    CONSTRAINT tasks_timeout_pos CHECK (timeout_seconds IS NULL OR timeout_seconds > 0)
);

-- 任务创建幂等键（CFAP-02 §6.2：任务创建 -> request_id）
CREATE UNIQUE INDEX IF NOT EXISTS uq_tasks_request_id ON tasks (request_id);

-- -----------------------------------------------------------------------------
-- 3.2 executions：执行记录表
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS executions (
    id                   UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    execution_code       VARCHAR(64) NOT NULL UNIQUE,
    task_id              UUID NOT NULL REFERENCES tasks(id),
    execution_no         INTEGER NOT NULL,
    status               VARCHAR(32) NOT NULL DEFAULT 'created',
    runtime_type         VARCHAR(32),
    runtime_execution_id VARCHAR(255),
    agent_id             UUID REFERENCES agents(id),
    model_id             UUID REFERENCES models(id),
    executor_id          UUID REFERENCES executors(id),
    idempotency_key      VARCHAR(128) NOT NULL UNIQUE,
    input_snapshot       JSONB NOT NULL DEFAULT '{}'::jsonb,
    output               JSONB,
    error_code           VARCHAR(64),
    error_message        TEXT,
    retry_of             UUID REFERENCES executions(id),
    estimated_cost       NUMERIC(18, 8),
    actual_cost          NUMERIC(18, 8),
    started_at           TIMESTAMPTZ,
    finished_at          TIMESTAMPTZ,
    created_at           TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT executions_status_check CHECK (status IN (
        'created', 'submitted', 'running', 'waiting', 'completed', 'failed',
        'cancelling', 'cancelled', 'interrupted', 'recovery_pending')),
    CONSTRAINT executions_execution_no_pos CHECK (execution_no > 0),
    CONSTRAINT executions_task_no_unique UNIQUE (task_id, execution_no),
    CONSTRAINT executions_estimated_cost_nonneg CHECK (estimated_cost IS NULL OR estimated_cost >= 0),
    CONSTRAINT executions_actual_cost_nonneg CHECK (actual_cost IS NULL OR actual_cost >= 0),
    CONSTRAINT executions_retry_of_not_self CHECK (retry_of IS NULL OR retry_of <> id)
);

-- -----------------------------------------------------------------------------
-- 3.4 agent_sessions：Session 映射表
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS agent_sessions (
    id                UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    task_id           UUID NOT NULL REFERENCES tasks(id),
    execution_id      UUID NOT NULL REFERENCES executions(id),
    agent_id          UUID REFERENCES agents(id),
    runtime_session_id VARCHAR(255) NOT NULL,
    session_status    VARCHAR(32),
    session_type      VARCHAR(32),
    workspace_path    TEXT,
    last_event_cursor TEXT,
    last_activity_at  TIMESTAMPTZ,
    created_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at        TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- 同一个 OpenMA Session 不得重复建立映射（CFAP-02 §3.4）
CREATE UNIQUE INDEX IF NOT EXISTS uq_agent_sessions_runtime_session_id
    ON agent_sessions (runtime_session_id);

-- -----------------------------------------------------------------------------
-- 3.7 task_events：任务事件表（追加写入）
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS task_events (
    id           UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    task_id      UUID NOT NULL REFERENCES tasks(id),
    event_type   VARCHAR(64) NOT NULL,
    from_status  VARCHAR(32),
    to_status    VARCHAR(32),
    event_data   JSONB NOT NULL DEFAULT '{}'::jsonb,
    actor        VARCHAR(128),
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT task_events_event_type_nonempty CHECK (length(event_type) > 0),
    CONSTRAINT task_events_from_status_check CHECK (from_status IS NULL OR from_status IN (
        'draft', 'pending_review', 'queued', 'dispatching', 'running',
        'awaiting_approval', 'retry_waiting', 'completed', 'accepted',
        'rejected', 'failed', 'cancelled')),
    CONSTRAINT task_events_to_status_check CHECK (to_status IS NULL OR to_status IN (
        'draft', 'pending_review', 'queued', 'dispatching', 'running',
        'awaiting_approval', 'retry_waiting', 'completed', 'accepted',
        'rejected', 'failed', 'cancelled'))
);

-- -----------------------------------------------------------------------------
-- 3.8 execution_events：执行事件表（追加 + (execution_id, runtime_event_id) 去重）
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS execution_events (
    id                UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    execution_id      UUID NOT NULL REFERENCES executions(id),
    runtime_event_id  VARCHAR(255) NOT NULL,
    event_type        VARCHAR(64) NOT NULL,
    sequence_no       BIGINT,
    event_cursor      TEXT,
    payload           JSONB NOT NULL DEFAULT '{}'::jsonb,
    processed         BOOLEAN NOT NULL DEFAULT FALSE,
    received_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    processed_at      TIMESTAMPTZ,
    CONSTRAINT execution_events_dedup UNIQUE (execution_id, runtime_event_id),
    CONSTRAINT execution_events_event_type_nonempty CHECK (length(event_type) > 0),
    CONSTRAINT execution_events_runtime_event_id_nonempty CHECK (length(runtime_event_id) > 0)
);

-- -----------------------------------------------------------------------------
-- 3.9 task_leases：任务租约表
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS task_leases (
    id            UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    task_id       UUID NOT NULL REFERENCES tasks(id),
    owner_id      VARCHAR(128) NOT NULL,
    lease_token   UUID NOT NULL UNIQUE,
    lease_status  VARCHAR(32) NOT NULL DEFAULT 'active',
    acquired_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    expires_at    TIMESTAMPTZ NOT NULL,
    heartbeat_at  TIMESTAMPTZ,
    released_at   TIMESTAMPTZ,
    CONSTRAINT task_leases_status_check CHECK (lease_status IN ('active', 'released', 'expired')),
    CONSTRAINT task_leases_owner_nonempty CHECK (length(owner_id) > 0),
    CONSTRAINT task_leases_expires_after_acquired CHECK (expires_at >= acquired_at)
);

-- 「同一个 Task 同一时刻只能存在一个有效租约」（CFAP-02 §3.9）
CREATE UNIQUE INDEX IF NOT EXISTS uq_task_leases_active_task
    ON task_leases (task_id) WHERE lease_status = 'active';

-- -----------------------------------------------------------------------------
-- 3.10 model_usages：模型用量表
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS model_usages (
    id                   UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    execution_id         UUID NOT NULL REFERENCES executions(id),
    model_id             UUID REFERENCES models(id),
    provider             VARCHAR(64),
    provider_request_id  VARCHAR(255),
    input_tokens         BIGINT NOT NULL DEFAULT 0,
    output_tokens        BIGINT NOT NULL DEFAULT 0,
    cached_input_tokens  BIGINT NOT NULL DEFAULT 0,
    usage_source         VARCHAR(32) NOT NULL DEFAULT 'unknown',
    raw_usage            JSONB NOT NULL DEFAULT '{}'::jsonb,
    occurred_at          TIMESTAMPTZ NOT NULL DEFAULT now(),
    created_at           TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT model_usages_source_check CHECK (usage_source IN (
        'provider_reported', 'runtime_reported', 'estimated', 'unknown')),
    CONSTRAINT model_usages_tokens_nonneg CHECK (
        input_tokens >= 0 AND output_tokens >= 0 AND cached_input_tokens >= 0)
);

-- -----------------------------------------------------------------------------
-- 3.11 cost_ledger：成本账本（追加写入，冲正不修改历史）
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS cost_ledger (
    id               UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    task_id          UUID NOT NULL REFERENCES tasks(id),
    execution_id     UUID REFERENCES executions(id),
    usage_id         UUID REFERENCES model_usages(id),
    cost_type        VARCHAR(32) NOT NULL,
    quantity         NUMERIC(24, 8) NOT NULL DEFAULT 0,
    unit_price       NUMERIC(24, 12),
    amount           NUMERIC(24, 12) NOT NULL,
    currency         VARCHAR(8),
    exchange_rate    NUMERIC(18, 8),
    amount_base      NUMERIC(24, 12),
    pricing_version  VARCHAR(64),
    -- 推导键最长 36(uuid) + 1 + 32(cost_type) + 1 + 64(pricing_version) = 134，故用 255
    idempotency_key  VARCHAR(255) NOT NULL UNIQUE,
    created_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT cost_ledger_cost_type_nonempty CHECK (length(cost_type) > 0),
    CONSTRAINT cost_ledger_exchange_rate_pos CHECK (exchange_rate IS NULL OR exchange_rate > 0)
);

-- -----------------------------------------------------------------------------
-- 3.12 approvals：审批记录表
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS approvals (
    id             UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    task_id        UUID NOT NULL REFERENCES tasks(id),
    execution_id   UUID REFERENCES executions(id),
    approval_type  VARCHAR(32) NOT NULL,
    status         VARCHAR(32) NOT NULL DEFAULT 'pending',
    requested_by   VARCHAR(128),
    reviewed_by    VARCHAR(128),
    decision       VARCHAR(32),
    reason         TEXT,
    created_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    reviewed_at    TIMESTAMPTZ,
    CONSTRAINT approvals_type_check CHECK (approval_type IN (
        'pre_execution', 'tool_permission', 'execution_checkpoint', 'final_acceptance')),
    CONSTRAINT approvals_status_check CHECK (status IN (
        'pending', 'approved', 'rejected', 'cancelled')),
    CONSTRAINT approvals_decision_check CHECK (decision IS NULL OR decision IN ('approved', 'rejected'))
);

-- -----------------------------------------------------------------------------
-- 3.13 artifacts：执行产物表
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS artifacts (
    id             UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    task_id        UUID NOT NULL REFERENCES tasks(id),
    execution_id   UUID REFERENCES executions(id),
    artifact_type  VARCHAR(32) NOT NULL,
    name           VARCHAR(255) NOT NULL,
    storage_uri    TEXT NOT NULL,
    checksum       VARCHAR(128),
    size_bytes     BIGINT,
    metadata       JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT artifacts_size_nonneg CHECK (size_bytes IS NULL OR size_bytes >= 0)
);

-- =============================================================================
-- 编号序列（task_code / execution_code）
-- =============================================================================
CREATE SEQUENCE IF NOT EXISTS cfap_task_code_seq START WITH 1;
CREATE SEQUENCE IF NOT EXISTS cfap_execution_code_seq START WITH 1;

-- =============================================================================
-- 索引（CFAP-02 §8.1 核心索引）
-- =============================================================================
CREATE INDEX IF NOT EXISTS idx_tasks_status ON tasks (status);
CREATE INDEX IF NOT EXISTS idx_tasks_priority ON tasks (priority);
CREATE INDEX IF NOT EXISTS idx_tasks_created_at ON tasks (created_at);
CREATE INDEX IF NOT EXISTS idx_tasks_agent_id ON tasks (agent_id);
-- 队列/列表查询：WHERE status = ? ORDER BY priority DESC, created_at DESC, id DESC
CREATE INDEX IF NOT EXISTS idx_tasks_queue_order
    ON tasks (status, priority DESC, created_at DESC, id DESC);

CREATE INDEX IF NOT EXISTS idx_executions_task_id ON executions (task_id);
CREATE INDEX IF NOT EXISTS idx_executions_status ON executions (status);
CREATE INDEX IF NOT EXISTS idx_executions_created_at ON executions (created_at);
CREATE INDEX IF NOT EXISTS idx_executions_retry_of ON executions (retry_of);

CREATE INDEX IF NOT EXISTS idx_agent_sessions_execution_id ON agent_sessions (execution_id);
CREATE INDEX IF NOT EXISTS idx_agent_sessions_task_id ON agent_sessions (task_id);

CREATE INDEX IF NOT EXISTS idx_task_events_task_id ON task_events (task_id);
CREATE INDEX IF NOT EXISTS idx_task_events_created_at ON task_events (created_at);

CREATE INDEX IF NOT EXISTS idx_execution_events_execution_id ON execution_events (execution_id);
CREATE INDEX IF NOT EXISTS idx_execution_events_processed ON execution_events (processed);
CREATE INDEX IF NOT EXISTS idx_execution_events_received_at ON execution_events (received_at);

CREATE INDEX IF NOT EXISTS idx_task_leases_task_id ON task_leases (task_id);
CREATE INDEX IF NOT EXISTS idx_task_leases_expires_at ON task_leases (expires_at);

CREATE INDEX IF NOT EXISTS idx_model_usages_execution_id ON model_usages (execution_id);
CREATE INDEX IF NOT EXISTS idx_model_usages_model_id ON model_usages (model_id);
CREATE INDEX IF NOT EXISTS idx_model_usages_occurred_at ON model_usages (occurred_at);

CREATE INDEX IF NOT EXISTS idx_cost_ledger_task_id ON cost_ledger (task_id);
CREATE INDEX IF NOT EXISTS idx_cost_ledger_execution_id ON cost_ledger (execution_id);
CREATE INDEX IF NOT EXISTS idx_cost_ledger_created_at ON cost_ledger (created_at);
CREATE INDEX IF NOT EXISTS idx_cost_ledger_usage_id ON cost_ledger (usage_id);

CREATE INDEX IF NOT EXISTS idx_approvals_task_id ON approvals (task_id);
CREATE INDEX IF NOT EXISTS idx_approvals_status ON approvals (status);
CREATE INDEX IF NOT EXISTS idx_approvals_created_at ON approvals (created_at);

CREATE INDEX IF NOT EXISTS idx_artifacts_task_id ON artifacts (task_id);
CREATE INDEX IF NOT EXISTS idx_artifacts_execution_id ON artifacts (execution_id);

-- =============================================================================
-- 追加写入保护（CFAP-02 §3.7 / §3.11：事件与成本账本不 UPDATE / DELETE）
-- =============================================================================
CREATE OR REPLACE FUNCTION cfap_forbid_mutation() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'table % is append-only: % is not allowed', TG_TABLE_NAME, TG_OP;
END;
$$;

-- execution_events 只允许把 processed / processed_at 从 FALSE 标记为 TRUE（单向）
CREATE OR REPLACE FUNCTION cfap_execution_events_guard() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'DELETE' THEN
        RAISE EXCEPTION 'execution_events is append-only: DELETE is not allowed';
    END IF;
    IF NEW.id IS DISTINCT FROM OLD.id
       OR NEW.execution_id IS DISTINCT FROM OLD.execution_id
       OR NEW.runtime_event_id IS DISTINCT FROM OLD.runtime_event_id
       OR NEW.event_type IS DISTINCT FROM OLD.event_type
       OR NEW.sequence_no IS DISTINCT FROM OLD.sequence_no
       OR NEW.event_cursor IS DISTINCT FROM OLD.event_cursor
       OR NEW.payload IS DISTINCT FROM OLD.payload
       OR NEW.received_at IS DISTINCT FROM OLD.received_at THEN
        RAISE EXCEPTION 'execution_events only allows updating processed / processed_at';
    END IF;
    IF OLD.processed AND NOT NEW.processed THEN
        RAISE EXCEPTION 'execution_events.processed only allows FALSE -> TRUE';
    END IF;
    IF OLD.processed_at IS NOT NULL AND NEW.processed_at IS NULL THEN
        RAISE EXCEPTION 'execution_events.processed_at cannot be cleared once set';
    END IF;
    RETURN NEW;
END;
$$;

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_trigger
        WHERE tgname = 'trg_cost_ledger_append_only' AND tgrelid = 'cost_ledger'::regclass
    ) THEN
        CREATE TRIGGER trg_cost_ledger_append_only
            BEFORE UPDATE OR DELETE ON cost_ledger
            FOR EACH ROW EXECUTE FUNCTION cfap_forbid_mutation();
    END IF;

    IF NOT EXISTS (
        SELECT 1 FROM pg_trigger
        WHERE tgname = 'trg_task_events_append_only' AND tgrelid = 'task_events'::regclass
    ) THEN
        CREATE TRIGGER trg_task_events_append_only
            BEFORE UPDATE OR DELETE ON task_events
            FOR EACH ROW EXECUTE FUNCTION cfap_forbid_mutation();
    END IF;

    IF NOT EXISTS (
        SELECT 1 FROM pg_trigger
        WHERE tgname = 'trg_execution_events_guard' AND tgrelid = 'execution_events'::regclass
    ) THEN
        CREATE TRIGGER trg_execution_events_guard
            BEFORE UPDATE OR DELETE ON execution_events
            FOR EACH ROW EXECUTE FUNCTION cfap_execution_events_guard();
    END IF;
END;
$$;
