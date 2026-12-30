CREATE TABLE install_service_pick (
    grant_id uuid NOT NULL,
    project_id uuid NOT NULL,
    service text NOT NULL,
    set_at timestamp with time zone DEFAULT now() NOT NULL,
    tenant_id text NOT NULL
);

ALTER TABLE install_service_pick ADD CONSTRAINT install_service_pick_grant_id_fkey FOREIGN KEY (grant_id) REFERENCES access_grant(id) ON DELETE CASCADE;

ALTER TABLE install_service_pick ADD CONSTRAINT install_service_pick_pkey PRIMARY KEY (project_id, service);

CREATE INDEX install_service_pick_grant ON install_service_pick USING btree (grant_id);

CREATE TRIGGER install_service_pick_notify AFTER INSERT OR DELETE OR UPDATE ON install_service_pick FOR EACH ROW EXECUTE FUNCTION access_notify();
