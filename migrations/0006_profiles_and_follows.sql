-- Profile fields live on the account row so existing users keep their
-- username-derived avatar fallback and empty optional fields.
ALTER TABLE users ADD COLUMN display_name TEXT;
ALTER TABLE users ADD COLUMN bio TEXT;
ALTER TABLE users ADD COLUMN website TEXT;
ALTER TABLE users ADD COLUMN location TEXT;
ALTER TABLE users ADD COLUMN readme TEXT NOT NULL DEFAULT '';

-- Directed user-to-user follows. Self-follow is rejected both here and by the
-- web layer; mutating endpoints require an active session and CSRF token.
CREATE TABLE follows (
    follower_id INTEGER NOT NULL REFERENCES users (id) ON DELETE CASCADE,
    followee_id INTEGER NOT NULL REFERENCES users (id) ON DELETE CASCADE,
    created_at  INTEGER NOT NULL,
    PRIMARY KEY (follower_id, followee_id),
    CHECK (follower_id <> followee_id)
);

CREATE INDEX follows_followee ON follows (followee_id, created_at DESC, follower_id);
CREATE INDEX follows_follower ON follows (follower_id, created_at DESC, followee_id);
