-- A small, fixed list, so fixed small keys. Attributes add meaning the source doesn't carry.
-- key -1 is the "unknown" member: a fact with an unexpected value still has a valid key.
CREATE TABLE star_next.dim_channel (
    channel_key    SMALLINT PRIMARY KEY,
    channel_name   TEXT     NOT NULL UNIQUE,
    is_text_based  BOOLEAN,
    is_real_time   BOOLEAN
);
INSERT INTO star_next.dim_channel VALUES
    (-1, 'unknown', NULL,  NULL),
    ( 1, 'call',    FALSE, TRUE),
    ( 2, 'chat',    TRUE,  TRUE),
    ( 3, 'email',   TRUE,  FALSE),
    ( 4, 'sms',     TRUE,  FALSE);
