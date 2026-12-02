-- This file should undo anything in `up.sql`

ALTER TABLE eval_job
    DROP COLUMN flake_inputs text[] NULL,
    DROP CONSTRAINT check_inputs_non_null,
    DROP CONSTRAINT adt,
    ADD CONSTRAINT adt CHECK (
        CASE type
            WHEN 'flake' THEN
                    store_path IS NOT NULL
                AND attrs IS NOT NULL
        END
    );
