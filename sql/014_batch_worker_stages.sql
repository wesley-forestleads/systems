-- 014: unlogged staging tables for CopyOut -> Python batch worker -> CopyIn bulk upserts (S1_fit / S2 / S3 / S4).
-- Rows are deleted atomically inside the same CTE that applies them to enrich_companies / enrich_people.
SET lock_timeout = '5s';

CREATE UNLOGGED TABLE IF NOT EXISTS public.enrich_icp_batch_stage (
  batch_id text NOT NULL,
  list_id bigint NOT NULL,
  company_id bigint NOT NULL,
  icp_status text,
  icp_fit boolean,
  icp_confidence numeric,
  icp_gate text,
  icp_reason text,
  icp_primary_service text,
  icp_answers text,
  icp_cost_usd numeric,
  icp_error text,
  started_at timestamptz,
  finished_at timestamptz,
  PRIMARY KEY (batch_id, company_id)
);

CREATE UNLOGGED TABLE IF NOT EXISTS public.enrich_email_batch_stage (
  batch_id text NOT NULL,
  list_id bigint NOT NULL,
  contact_id bigint NOT NULL,
  company_id bigint,
  email_status text,
  final_email text,
  email_source text,
  stop_reason text,
  apollo_email text,
  apollo_status text,
  apollo_reason text,
  trykitt_email text,
  trykitt_status text,
  is_accept_all boolean,
  bouncer_calls integer,
  trykitt_calls integer,
  email_cost_usd numeric,
  email_error text,
  started_at timestamptz,
  finished_at timestamptz,
  PRIMARY KEY (batch_id, contact_id)
);

CREATE UNLOGGED TABLE IF NOT EXISTS public.enrich_pers_batch_stage (
  batch_id text NOT NULL,
  list_id bigint NOT NULL,
  company_id bigint NOT NULL,
  pers_status text,
  personalization text,
  personalization_source text,
  case_study_line text,
  achievement_line text,
  target_icp text,
  variable_1 text,
  research_json text,
  pers_input_tokens integer,
  pers_output_tokens integer,
  pers_cost_usd numeric,
  pers_error text,
  started_at timestamptz,
  finished_at timestamptz,
  PRIMARY KEY (batch_id, company_id)
);

GRANT SELECT, INSERT, UPDATE, DELETE ON public.enrich_icp_batch_stage TO kestra_enrich;
GRANT SELECT, INSERT, UPDATE, DELETE ON public.enrich_email_batch_stage TO kestra_enrich;
GRANT SELECT, INSERT, UPDATE, DELETE ON public.enrich_pers_batch_stage TO kestra_enrich;
