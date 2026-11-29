-- A read starts at an offset, and must find the batch that holds it. The
-- primary key orders batches by their first offset, which makes SQLite scan
-- the whole partition to find the batch whose last offset is at the read.
-- This index lets it find that batch directly.

create index batches_by_last_offset
    on batches (stream_id, partition, last_offset);
