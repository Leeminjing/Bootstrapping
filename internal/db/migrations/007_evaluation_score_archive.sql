-- Existing terminal trials already settled their samples.
ALTER TABLE evaluation_trials ADD COLUMN score_archived boolean NOT NULL DEFAULT false;
