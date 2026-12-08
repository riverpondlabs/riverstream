-- A stream's log: the partitions of the one stream this file keeps, and the
-- batches and producer state kept for them. Which stream it is, the catalog
-- beside this directory says: the file is named for the stream's id.

create table stream_partitions (
    partition         integer primary key,
    log_start_offset  integer not null default 0,  -- the lowest offset in the log
    log_end_offset    integer not null default 0,  -- the offset the next record gets
    size_bytes        integer not null default 0   -- encoded size of the records
) without rowid;

-- One row per record batch, as the catalog kept them when every log was in
-- the one file. The header's fields are repeated as columns for the ones
-- queries search on; the rest stay in "data", which is the batch as the wire
-- format spells it out.
create table batches (
    partition      integer not null,
    first_offset   integer not null,
    last_offset    integer not null,
    max_timestamp  integer not null,
    size_bytes     integer not null,
    data           blob    not null,
    primary key (partition, first_offset)
) without rowid;

-- A read starts at an offset, and must find the batch that holds it. The
-- primary key orders batches by their first offset, which makes SQLite scan
-- the whole partition to find the batch whose last offset is at the read.
-- This index lets it find that batch directly.
create index batches_by_last_offset
    on batches (partition, last_offset);

create index batches_by_timestamp
    on batches (partition, max_timestamp);

-- What a partition remembers about an idempotent producer.
create table producers (
    partition      integer not null,
    producer_id    integer not null,
    epoch          integer not null,
    last_sequence  integer not null,
    latest_offset  integer not null,  -- where the producer's latest batch starts
    recent         blob    not null,  -- the producer's last batches, as JSON
    primary key (partition, producer_id)
) without rowid;
