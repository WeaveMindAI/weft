CREATE TABLE IF NOT EXISTS sent_call (
            -- The run the call's event starts, which names the call too
            -- (`weft_core::door_fire::run_of_fire`).
            run_id UUID PRIMARY KEY,
            project_id UUID NOT NULL REFERENCES project(id) ON DELETE CASCADE,
            -- The run that made the call.
            sent_by UUID NOT NULL,
            -- How many sends in a row led to `run_id`. 0: its event starts
            -- the count again, or the call sent none.
            in_a_row BIGINT NOT NULL CHECK (in_a_row >= 0),
            -- When the call was first carried out, in milliseconds: of two
            -- under one key, the later wins.
            sent_ms BIGINT NOT NULL,
            -- Whether what it asked for is done: the event was taken or
            -- waits for its date, or the one to take back was looked for.
            done BOOLEAN NOT NULL,
            -- Whether a call that takes an event back found one.
            took_back BOOLEAN
        );
CREATE INDEX IF NOT EXISTS idx_sent_call_age ON sent_call(project_id, sent_ms);
CREATE TABLE IF NOT EXISTS dated_send (
            project_id UUID NOT NULL REFERENCES project(id) ON DELETE CASCADE,
            -- The trigger, spelled as its activation is keyed
            -- (`trigger_activation.trigger`), and whose copy of it: ''
            -- for the shared one.
            trigger TEXT NOT NULL,
            instance_id TEXT NOT NULL,
            -- The instance whose run sent it, '' for a run of none: a key
            -- is that instance's own, so one never replaces or takes back
            -- what another sent to a trigger they share.
            sender_instance_id TEXT NOT NULL,
            key TEXT NOT NULL,
            -- The date it was sent for, in milliseconds.
            at_ms BIGINT NOT NULL,
            -- When the call that sent it was first carried out
            -- (`sent_call.sent_ms`).
            sent_ms BIGINT NOT NULL,
            -- When the sweep looks at it next: its date, later once a look
            -- could not move it. NULL: its date came while its trigger was
            -- down for maintenance, infra or a resync, and it waits for the
            -- trigger to be back, or for that to be over.
            look_unix BIGINT,
            -- The first look of the ones in a row that could not move it.
            failing_since BIGINT,
            -- What the trigger wakes with, as its JSON text. NULL: the
            -- trigger's own event for that date, asked of the listener
            -- when it comes.
            payload TEXT,
            -- The event's id, which names the run it starts.
            fire_id UUID NOT NULL UNIQUE,
            PRIMARY KEY (project_id, trigger, instance_id, sender_instance_id, key)
        );
CREATE INDEX IF NOT EXISTS idx_dated_send_look ON dated_send(look_unix);
CREATE INDEX IF NOT EXISTS idx_dated_send_sample ON dated_send(project_id, trigger, instance_id, fire_id);
CREATE TABLE IF NOT EXISTS dated_lost (
            project_id UUID NOT NULL REFERENCES project(id) ON DELETE CASCADE,
            trigger TEXT NOT NULL,
            instance_id TEXT NOT NULL,
            count BIGINT NOT NULL,
            -- When the last one was dropped, and why.
            last_unix BIGINT NOT NULL,
            why TEXT NOT NULL,
            PRIMARY KEY (project_id, trigger, instance_id)
        );
