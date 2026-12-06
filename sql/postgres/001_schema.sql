CREATE TABLE tenants (
    id         SERIAL PRIMARY KEY,
    name       TEXT        NOT NULL,
    plan       TEXT        NOT NULL CHECK (plan IN ('free', 'pro', 'enterprise')),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE api_keys (
    id         SERIAL PRIMARY KEY,
    tenant_id  INT         NOT NULL REFERENCES tenants (id),
    key_hash   TEXT        NOT NULL UNIQUE,  -- sha256 hex of the raw key; raw keys are never stored
    label      TEXT,
    active     BOOLEAN     NOT NULL DEFAULT TRUE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX api_keys_tenant_idx ON api_keys (tenant_id);

-- 1000 tenants. Plan rule: every 10th is enterprise, every 3rd is pro, rest free.
INSERT INTO tenants (id, name, plan)
SELECT i,
       'tenant-' || i,
       CASE WHEN i % 10 = 0 THEN 'enterprise' WHEN i % 3 = 0 THEN 'pro' ELSE 'free' END
FROM generate_series(1, 1000) AS i;
SELECT setval('tenants_id_seq', 1000);

-- Demo keys (NOT secrets: these are for local development only).
INSERT INTO api_keys (tenant_id, key_hash, label) VALUES
  (1,  encode(sha256('sk_free_demo'::bytea), 'hex'), 'demo free'),
  (3,  encode(sha256('sk_pro_demo'::bytea),  'hex'), 'demo pro'),
  (10, encode(sha256('sk_ent_demo'::bytea),  'hex'), 'demo enterprise');

-- Load-test keys: sk_load_1 .. sk_load_200 for tenants 1..200.
INSERT INTO api_keys (tenant_id, key_hash, label)
SELECT i, encode(sha256(('sk_load_' || i)::bytea), 'hex'), 'load test'
FROM generate_series(1, 200) AS i;
