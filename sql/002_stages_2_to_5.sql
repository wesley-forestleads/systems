-- Stages 2 to 5 of the lead-enrichment pipeline: columns and one new working table.
-- Additive only. Run as the database owner (leads). Safe to run twice.

BEGIN;

-- Stage 2 (ICP fit) and stage 4 (personalization): one row per company, same table as stage 1.
ALTER TABLE public.enrich_companies
  ADD COLUMN IF NOT EXISTS icp_status          text CHECK (icp_status IN ('OK','ERROR')),
  ADD COLUMN IF NOT EXISTS icp_fit             boolean,
  ADD COLUMN IF NOT EXISTS icp_confidence      numeric(5,4),
  ADD COLUMN IF NOT EXISTS icp_gate            text,
  ADD COLUMN IF NOT EXISTS icp_reason          text,
  ADD COLUMN IF NOT EXISTS icp_primary_service text,
  ADD COLUMN IF NOT EXISTS icp_answers         jsonb,
  ADD COLUMN IF NOT EXISTS icp_cost_usd        numeric(12,6),
  ADD COLUMN IF NOT EXISTS icp_error           text,
  ADD COLUMN IF NOT EXISTS icp_batch_id        text,
  ADD COLUMN IF NOT EXISTS icp_started_at      timestamptz,
  ADD COLUMN IF NOT EXISTS icp_finished_at     timestamptz,
  ADD COLUMN IF NOT EXISTS pers_status           text CHECK (pers_status IN ('OK','ERROR')),
  ADD COLUMN IF NOT EXISTS personalization       text,
  ADD COLUMN IF NOT EXISTS personalization_source text,
  ADD COLUMN IF NOT EXISTS case_study_line       text,
  ADD COLUMN IF NOT EXISTS achievement_line      text,
  ADD COLUMN IF NOT EXISTS variable_1            text,
  ADD COLUMN IF NOT EXISTS research_json         jsonb,
  ADD COLUMN IF NOT EXISTS pers_input_tokens     integer,
  ADD COLUMN IF NOT EXISTS pers_output_tokens    integer,
  ADD COLUMN IF NOT EXISTS pers_cost_usd         numeric(12,6),
  ADD COLUMN IF NOT EXISTS pers_error            text,
  ADD COLUMN IF NOT EXISTS pers_batch_id         text,
  ADD COLUMN IF NOT EXISTS pers_started_at       timestamptz,
  ADD COLUMN IF NOT EXISTS pers_finished_at      timestamptz;

CREATE INDEX IF NOT EXISTS enrich_companies_icp_idx  ON public.enrich_companies (list_id, icp_status, icp_fit);
CREATE INDEX IF NOT EXISTS enrich_companies_pers_idx ON public.enrich_companies (list_id, pers_status);

-- Stage 3 (email) and stage 5 (final status): one row per person.
CREATE TABLE IF NOT EXISTS public.enrich_people (
  list_id         bigint NOT NULL,
  contact_id      bigint NOT NULL REFERENCES public.contacts(id) ON DELETE CASCADE,
  company_id      bigint,
  -- stage 3
  email_status    text CHECK (email_status IN ('OK','STOPPED','ERROR')),
  final_email     text,
  email_source    text,
  stop_reason     text,
  apollo_email    text,
  apollo_status   text,
  apollo_reason   text,
  trykitt_email   text,
  trykitt_status  text,
  is_accept_all   boolean,
  bouncer_calls   integer,
  trykitt_calls   integer,
  email_cost_usd  numeric(12,6),
  email_error     text,
  email_batch_id  text,
  email_started_at  timestamptz,
  email_finished_at timestamptz,
  -- stage 5
  final_status    text CHECK (final_status IN ('READY','STOPPED')),
  final_reason    text,
  finalized_at    timestamptz,
  updated_at      timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (list_id, contact_id)
);
CREATE INDEX IF NOT EXISTS enrich_people_company_idx ON public.enrich_people (list_id, company_id);
CREATE INDEX IF NOT EXISTS enrich_people_email_idx   ON public.enrich_people (list_id, email_status);
CREATE INDEX IF NOT EXISTS enrich_people_final_idx   ON public.enrich_people (list_id, final_status);

-- Kestra's login: read the Apollo emails, write only the two working tables.
GRANT SELECT ON public.contact_emails TO kestra_enrich;
GRANT SELECT, INSERT, UPDATE ON public.enrich_people TO kestra_enrich;

COMMIT;
