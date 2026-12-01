-- Agent-to-operator requests. Only opaque references enter the resolution JSON.
CREATE TABLE IF NOT EXISTS operator_requests (
 id BIGSERIAL PRIMARY KEY,
 task_id BIGINT NOT NULL REFERENCES tasks(id) ON DELETE CASCADE,
 intent_id BIGINT REFERENCES exploration_nodes(id) ON DELETE SET NULL,
 category TEXT NOT NULL CHECK(category IN ('network_unreachable','auth_required','proxy_or_vpn','scope_confirm','env_missing','other')),
 severity TEXT NOT NULL CHECK(severity IN ('blocking_task','blocking_intent','advisory')),
 fingerprint TEXT NOT NULL,
 scope TEXT NOT NULL DEFAULT '',
 title TEXT NOT NULL,
 detail TEXT NOT NULL,
 required_fields JSONB NOT NULL DEFAULT '[]',
 status TEXT NOT NULL DEFAULT 'open' CHECK(status IN ('open','resolved','dismissed')),
 resolution JSONB,
 created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
 resolved_at TIMESTAMPTZ
);
CREATE UNIQUE INDEX IF NOT EXISTS idx_opreq_open_dedup ON operator_requests(task_id,fingerprint) WHERE status='open';
CREATE TABLE IF NOT EXISTS operator_request_intents (
 request_id BIGINT NOT NULL REFERENCES operator_requests(id) ON DELETE CASCADE,
 intent_id BIGINT NOT NULL REFERENCES exploration_nodes(id) ON DELETE CASCADE,
 PRIMARY KEY(request_id,intent_id)
);
CREATE TABLE IF NOT EXISTS operator_request_vault (
 request_id BIGINT PRIMARY KEY REFERENCES operator_requests(id) ON DELETE CASCADE,
 sealed_values TEXT NOT NULL
);
