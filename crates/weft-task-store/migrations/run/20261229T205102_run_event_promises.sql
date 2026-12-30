ALTER TABLE signal ADD COLUMN asked_upto bigint DEFAULT 0 NOT NULL;

ALTER TABLE signal ADD COLUMN kept_back bigint DEFAULT 0 NOT NULL;

ALTER TABLE signal ADD COLUMN missed_at_unix bigint;

ALTER TABLE signal ADD COLUMN missed_why text;

ALTER TABLE signal ADD COLUMN wakes_for_room boolean DEFAULT true NOT NULL;

CREATE OR REPLACE FUNCTION signal_access_stale()
 RETURNS trigger
 LANGUAGE plpgsql
AS $function$
            BEGIN
                -- The rows it writes, locked in token order first, the
                -- order everything that locks several signals takes
                -- them in.
                PERFORM 1 FROM signal
                 WHERE access_id = OLD.id::text
                   AND ((NOT holds AND NOT access_stale) OR (holds AND held_failed IS NOT NULL))
                 ORDER BY token FOR UPDATE;
                UPDATE signal SET access_stale = TRUE
                 WHERE access_id = OLD.id::text AND NOT holds AND NOT access_stale;
                IF TG_OP = 'UPDATE' THEN
                    UPDATE signal SET held_failed = NULL
                     WHERE access_id = OLD.id::text AND holds AND held_failed IS NOT NULL;
                END IF;
                PERFORM pg_notify('weft_access_remade', OLD.id::text);
                RETURN NULL;
            END;
            $function$
;

CREATE INDEX idx_signal_room_owed ON signal USING btree (token) WHERE (kept_back > asked_upto);
