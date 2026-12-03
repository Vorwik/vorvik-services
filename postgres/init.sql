-- VORWIK PMS PostgreSQL 16 Initialization
-- Enforces bounded-context schema isolation, UUIDs, btree_gist for non-overlapping stays,
-- and Row-Level Security (RLS) tenant-context helpers.

CREATE EXTENSION IF NOT EXISTS "uuid-ossp";
CREATE EXTENSION IF NOT EXISTS "btree_gist";

-- Bounded-context schemas (1 per microservice)
CREATE SCHEMA IF NOT EXISTS iam;   -- Identity & Access Service
CREATE SCHEMA IF NOT EXISTS prop;  -- Property & Room Inventory Service
CREATE SCHEMA IF NOT EXISTS res;   -- Reservation & Rates Service
CREATE SCHEMA IF NOT EXISTS gst;   -- Guest CRM Service
CREATE SCHEMA IF NOT EXISTS bil;   -- Billing, Folios & Payments Service
CREATE SCHEMA IF NOT EXISTS ops;   -- Operations (Front Desk, Housekeeping, Maintenance)
CREATE SCHEMA IF NOT EXISTS ana;   -- Analytics & Read Models Service

-- Helper function for RLS tenant isolation policies
CREATE OR REPLACE FUNCTION iam.current_org_id() RETURNS uuid AS $$
BEGIN
  RETURN NULLIF(current_setting('app.current_org_id', true), '')::uuid;
END;
$$ LANGUAGE plpgsql STABLE;

-- Shared Transactional Outbox table per bounded context (example core outbox in iam/public)
CREATE TABLE IF NOT EXISTS public.outbox_events (
    id              UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    organization_id UUID NOT NULL,
    property_id     UUID,
    aggregate_type  VARCHAR(64) NOT NULL,
    aggregate_id    UUID NOT NULL,
    event_type      VARCHAR(128) NOT NULL,
    schema_version  INT NOT NULL DEFAULT 1,
    payload         JSONB NOT NULL,
    correlation_id  VARCHAR(128),
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    published_at    TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS idx_outbox_unpublished
    ON public.outbox_events (created_at)
    WHERE published_at IS NULL;

-- Consumer deduplication table for idempotent event handling
CREATE TABLE IF NOT EXISTS public.processed_events (
    event_id      UUID NOT NULL,
    consumer_name VARCHAR(128) NOT NULL,
    processed_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (event_id, consumer_name)
);

-- API Idempotency keys table (scoped by tenant + endpoint + key)
CREATE TABLE IF NOT EXISTS public.idempotency_keys (
    organization_id UUID NOT NULL,
    endpoint        VARCHAR(255) NOT NULL,
    idempotency_key VARCHAR(255) NOT NULL,
    response_status INT NOT NULL,
    response_body   JSONB NOT NULL,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (organization_id, endpoint, idempotency_key)
);
