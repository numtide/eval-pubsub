-- Your SQL goes here

ALTER TABLE eval_job
    ADD COLUMN flake_inputs text[] NULL,
    ADD CONSTRAINT check_inputs_non_null CHECK (
        CASE
            WHEN flake_inputs IS NOT NULL THEN array_position(flake_inputs, null) IS NULL
        END
    ),
    DROP CONSTRAINT adt,
    ADD CONSTRAINT adt CHECK (
        CASE type
            WHEN 'flake' THEN
                    store_path IS NOT NULL
                AND attrs IS NOT NULL
                AND flake_inputs IS NOT NULL
        END
    );
