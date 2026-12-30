CREATE TABLE output_weight (
    at_unix bigint NOT NULL,
    bytes bigint NOT NULL,
    cut boolean NOT NULL,
    node_id text NOT NULL,
    port text NOT NULL,
    project_id uuid NOT NULL
);

ALTER TABLE output_weight ADD CONSTRAINT output_weight_pkey PRIMARY KEY (project_id, node_id, port);
