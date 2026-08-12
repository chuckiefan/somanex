-- Activity session-level aggregate columns (ADR-0009).
--
-- Adds nullable aggregate columns to activities, sourced from the FIT
-- `session` message. All nullable: Apple Watch exports lack cadence and
-- calories, so those columns are NULL for Apple Watch Activities. The
-- existing activities / streams / stream_summaries tables (0001_init.sql)
-- are otherwise unchanged.
--
-- NOTE: each ALTER TABLE is a separate ;-terminated statement; the migration
-- runner's _split_sql scanner yields one statement per ALTER correctly.

ALTER TABLE activities ADD COLUMN total_ascent_m       REAL;
ALTER TABLE activities ADD COLUMN total_descent_m      REAL;
ALTER TABLE activities ADD COLUMN total_calories       INTEGER;
ALTER TABLE activities ADD COLUMN avg_heart_rate       INTEGER;
ALTER TABLE activities ADD COLUMN max_heart_rate       INTEGER;
ALTER TABLE activities ADD COLUMN avg_speed_ms         REAL;
ALTER TABLE activities ADD COLUMN max_speed_ms         REAL;
ALTER TABLE activities ADD COLUMN total_moving_time_s  INTEGER;
ALTER TABLE activities ADD COLUMN avg_cadence_rpm      INTEGER;
ALTER TABLE activities ADD COLUMN max_cadence_rpm      INTEGER;
