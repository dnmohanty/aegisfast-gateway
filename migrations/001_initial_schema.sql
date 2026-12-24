CREATE EXTENSION IF NOT EXISTS pgcrypto;

CREATE TABLE IF NOT EXISTS tenants (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    name TEXT NOT NULL UNIQUE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS virtual_keys (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id UUID NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
    name TEXT NOT NULL,
    key_prefix TEXT NOT NULL,
    key_hash TEXT NOT NULL UNIQUE,
    allowed_models TEXT[] NOT NULL DEFAULT '{}',
    rpm_limit INT NOT NULL DEFAULT 60 CHECK (rpm_limit > 0),
    tpm_limit INT NOT NULL DEFAULT 100000 CHECK (tpm_limit > 0),
    budget_cap_usd NUMERIC(14, 6) NOT NULL CHECK (budget_cap_usd >= 0),
    spent_usd NUMERIC(14, 6) NOT NULL DEFAULT 0 CHECK (spent_usd >= 0),
    revoked_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_virtual_keys_tenant_id ON virtual_keys (tenant_id);

CREATE TABLE IF NOT EXISTS model_pricing (
    provider TEXT NOT NULL,
    model TEXT NOT NULL,
    input_cost_per_1m_usd NUMERIC(14, 6) NOT NULL CHECK (input_cost_per_1m_usd >= 0),
    output_cost_per_1m_usd NUMERIC(14, 6) NOT NULL CHECK (output_cost_per_1m_usd >= 0),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (provider, model)
);

CREATE TABLE IF NOT EXISTS usage_ledger (
    id BIGSERIAL PRIMARY KEY,
    request_id TEXT NOT NULL UNIQUE,
    tenant_id UUID NOT NULL REFERENCES tenants(id),
    virtual_key_id UUID NOT NULL REFERENCES virtual_keys(id),
    requested_model TEXT NOT NULL,
    primary_provider TEXT NOT NULL,
    served_provider TEXT NOT NULL,
    served_model TEXT NOT NULL,
    input_tokens INT NOT NULL DEFAULT 0 CHECK (input_tokens >= 0),
    output_tokens INT NOT NULL DEFAULT 0 CHECK (output_tokens >= 0),
    cost_usd NUMERIC(14, 6) NOT NULL DEFAULT 0 CHECK (cost_usd >= 0),
    status_code INT NOT NULL,
    ttft_ms DOUBLE PRECISION,
    duration_ms DOUBLE PRECISION NOT NULL,
    attempts INT NOT NULL DEFAULT 1 CHECK (attempts > 0),
    failover_reason TEXT,
    cache_hit BOOLEAN NOT NULL DEFAULT FALSE,
    aborted_early BOOLEAN NOT NULL DEFAULT FALSE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_usage_ledger_key_created
    ON usage_ledger (virtual_key_id, created_at DESC);

CREATE INDEX IF NOT EXISTS idx_usage_ledger_tenant_created
    ON usage_ledger (tenant_id, created_at DESC);

INSERT INTO model_pricing (provider, model, input_cost_per_1m_usd, output_cost_per_1m_usd)
VALUES
    ('mock', 'mock-fast', 0.100000, 0.200000),
    ('mock', 'mock-chaos', 0.150000, 0.300000),
    ('groq', 'openai/gpt-oss-20b', 0.075000, 0.300000),
    ('groq', 'openai/gpt-oss-120b', 0.150000, 0.600000),
    ('gemini', 'gemini-3.8-flash', 0.100000, 0.400000)
ON CONFLICT (provider, model) DO NOTHING;
