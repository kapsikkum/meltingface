-- Measured repository activity.
--
-- Counts successful full-file HTTP responses attributed to one repository.
-- Daily rows are UTC day numbers (unix seconds / 86400) with bounded retention;
-- the totals row keeps the all-time measured total and the measurement start.
-- No user, IP, path, credential or upstream data is stored here.
CREATE TABLE repo_activity_totals (
    repo_id           TEXT    PRIMARY KEY REFERENCES repos (id) ON DELETE CASCADE,
    file_responses    INTEGER NOT NULL CHECK (file_responses >= 0),
    first_recorded_at INTEGER NOT NULL
);

CREATE TABLE repo_activity_daily (
    repo_id        TEXT    NOT NULL REFERENCES repos (id) ON DELETE CASCADE,
    day            INTEGER NOT NULL,
    file_responses INTEGER NOT NULL CHECK (file_responses > 0),
    PRIMARY KEY (repo_id, day)
);

CREATE INDEX repo_activity_daily_day ON repo_activity_daily (day);
