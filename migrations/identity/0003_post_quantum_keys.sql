-- Identity step 3 (RFC-028 Phase 4b): the hash of the post-quantum keys a
-- user or a node will sign with, published while an Ed25519 signature still
-- proves who published it. Never changed once recorded.
CREATE TABLE key_commitments (
    subject_kind     TEXT NOT NULL,    -- 'user' or 'node'
    subject_id       INTEGER NOT NULL, -- user_id or node_id
    generation       INTEGER NOT NULL, -- of the key it was signed with (user_keys, node_keys)
    commitment       BLOB NOT NULL,    -- canonical KeyCommitment (two suites, hash)
    committed_height INTEGER NOT NULL, -- one made after Ed25519 falls proves nothing

    PRIMARY KEY (subject_kind, subject_id, generation)
);

-- The weakest suites a node's staged version still works with (RFC-028 §Suite
-- Floor), as that version says; NULL without one, or if it is not newer.
ALTER TABLE nodes ADD COLUMN staged_kem_write_floor INTEGER;
ALTER TABLE nodes ADD COLUMN staged_kem_read_floor INTEGER;
