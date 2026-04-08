-- Latin Squares — unified schema (Neon PostgreSQL)

CREATE TABLE IF NOT EXISTS tasks (
    id               SERIAL PRIMARY KEY,
    task_type        VARCHAR(20)  NOT NULL,
    n                INTEGER      NOT NULL,
    square           JSONB        NOT NULL,
    status           VARCHAR(20)  NOT NULL DEFAULT 'pending',
    assigned_to      VARCHAR(10),
    run_mode         VARCHAR(10),
    error_msg        TEXT,
    result           JSONB,
    created_time     TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    assigned_time    TIMESTAMPTZ,
    submitted_time   TIMESTAMPTZ,
    finished_time    TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS idx_tasks_status      ON tasks (status);
CREATE INDEX IF NOT EXISTS idx_tasks_assigned_to ON tasks (assigned_to);
CREATE INDEX IF NOT EXISTS idx_tasks_type        ON tasks (task_type);
CREATE INDEX IF NOT EXISTS idx_tasks_run_mode    ON tasks (run_mode);

-- Среднее время выполнения задачи по системе и n.
-- cluster_avg_sec / boinc_avg_sec — обновляются при каждом завершении задачи.
-- cluster_cold_sec / boinc_cold_sec — записываются один раз при холодном старте,
--   не обновляются в процессе бенчмарков (эталонные значения).
CREATE TABLE IF NOT EXISTS system_perf (
    n                INTEGER          NOT NULL,
    run_mode         TEXT             NOT NULL,
    cluster_avg_sec  DOUBLE PRECISION,
    boinc_avg_sec    DOUBLE PRECISION,
    cluster_samples  INTEGER          NOT NULL DEFAULT 0,
    boinc_samples    INTEGER          NOT NULL DEFAULT 0,
    cluster_cold_sec DOUBLE PRECISION,
    boinc_cold_sec   DOUBLE PRECISION,
    updated_at       TIMESTAMPTZ      NOT NULL DEFAULT NOW(),
    PRIMARY KEY (n, run_mode)
);

-- Интервалы вычислений по узлам (raw данные для подсчёта загруженности).
-- Заполняется slurm_daemon (кластер) и assimilator (BOINC).
-- Для BOINC с quorum=2 фиксируются все клиенты (не только canonical).
CREATE TABLE IF NOT EXISTS node_intervals (
    id               SERIAL      PRIMARY KEY,
    task_id          INTEGER     NOT NULL REFERENCES tasks(id),
    node_id          TEXT        NOT NULL,
    system           TEXT        NOT NULL,
    shard_index      INTEGER     NOT NULL DEFAULT 0,
    shard_total      INTEGER     NOT NULL DEFAULT 1,
    comp_start_time  TIMESTAMPTZ,
    comp_finish_time TIMESTAMPTZ,
    is_canonical     BOOLEAN     DEFAULT NULL,
    num_cpu          INTEGER
);

CREATE INDEX IF NOT EXISTS idx_node_intervals_task   ON node_intervals (task_id);
CREATE INDEX IF NOT EXISTS idx_node_intervals_node   ON node_intervals (node_id);
