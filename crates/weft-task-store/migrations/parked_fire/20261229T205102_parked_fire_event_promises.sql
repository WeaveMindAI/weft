ALTER TABLE parked_fire ADD COLUMN held_until bigint;

ALTER TABLE parked_fire ADD COLUMN released integer DEFAULT 0 NOT NULL;
