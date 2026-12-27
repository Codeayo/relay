-- Relay schema. Idempotent: safe to run on every start.

CREATE TABLE IF NOT EXISTS relay_jobs (
    id              bigserial PRIMARY KEY,
    queue           text        NOT NULL DEFAULT 'default',
    kind            text        NOT NULL,
    payload         jsonb       NOT NULL DEFAULT '{}'::jsonb,
    status          text        NOT NULL
        CHECK (status IN ('waiting', 'queued', 'running', 'succeeded', 'dead', 'cancelled')),
    priority        int         NOT NULL DEFAULT 0,
    attempts        int         NOT NULL DEFAULT 0,  -- also the fencing token for a lease
    max_attempts    int         NOT NULL DEFAULT 5 CHECK (max_attempts > 0),
    timeout_s       double precision NOT NULL DEFAULT 300,
    run_at          timestamptz NOT NULL DEFAULT now(),
    lease_until     timestamptz,
    worker_id       text,
    idempotency_key text,
    workflow_id     uuid,
    pending_deps    int         NOT NULL DEFAULT 0,
    result          jsonb,
    last_error      text,
    created_at      timestamptz NOT NULL DEFAULT now(),
    started_at      timestamptz,
    finished_at     timestamptz
);

-- One job per (queue, key): retried enqueues return the original job.
CREATE UNIQUE INDEX IF NOT EXISTS relay_jobs_idem
    ON relay_jobs (queue, idempotency_key) WHERE idempotency_key IS NOT NULL;

-- The dequeue query walks this partial index only (just ready rows).
CREATE INDEX IF NOT EXISTS relay_jobs_ready
    ON relay_jobs (queue, priority DESC, run_at, id) WHERE status = 'queued';

-- The reaper finds expired leases here.
CREATE INDEX IF NOT EXISTS relay_jobs_leases
    ON relay_jobs (lease_until) WHERE status = 'running';

CREATE INDEX IF NOT EXISTS relay_jobs_workflow ON relay_jobs (workflow_id)
    WHERE workflow_id IS NOT NULL;

CREATE INDEX IF NOT EXISTS relay_jobs_finished ON relay_jobs (finished_at)
    WHERE finished_at IS NOT NULL;

-- Workflow edges: job_id runs after depends_on succeeds.
CREATE TABLE IF NOT EXISTS relay_job_deps (
    job_id     bigint NOT NULL REFERENCES relay_jobs (id) ON DELETE CASCADE,
    depends_on bigint NOT NULL REFERENCES relay_jobs (id) ON DELETE CASCADE,
    PRIMARY KEY (job_id, depends_on),
    CHECK (job_id <> depends_on)
);
CREATE INDEX IF NOT EXISTS relay_job_deps_parent ON relay_job_deps (depends_on);

CREATE TABLE IF NOT EXISTS relay_schedules (
    name        text PRIMARY KEY,
    cron        text        NOT NULL,
    queue       text        NOT NULL DEFAULT 'default',
    kind        text        NOT NULL,
    payload     jsonb       NOT NULL DEFAULT '{}'::jsonb,
    next_run_at timestamptz NOT NULL,
    enabled     boolean     NOT NULL DEFAULT true
);

-- Wake idle workers the moment a job becomes runnable instead of polling.
CREATE OR REPLACE FUNCTION relay_notify() RETURNS trigger AS $$
BEGIN
    PERFORM pg_notify('relay_jobs', NEW.queue);
    RETURN NULL;
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS relay_jobs_notify ON relay_jobs;
CREATE TRIGGER relay_jobs_notify
    AFTER INSERT OR UPDATE OF status ON relay_jobs
    FOR EACH ROW WHEN (NEW.status = 'queued')
    EXECUTE FUNCTION relay_notify();
