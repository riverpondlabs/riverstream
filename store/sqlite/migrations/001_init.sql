-- The log and everything kept beside it.
--
-- Streams are rows in "streams", addressed elsewhere by their "seq". The
-- tables that hang off a stream reference it with "on delete cascade", so
-- deleting a stream deletes its records, its idempotent producer state and
-- the positions consumer groups committed to it.

create table meta (
    key   text primary key,
    value text not null
) without rowid;

create table streams (
    seq         integer primary key,
    id          blob   not null unique,   -- 16 bytes, a version 4 UUID
    name        text   not null unique,
    partitions  integer not null,
    created_at  integer not null          -- milliseconds since the epoch
);

create table stream_partitions (
    stream_id       integer not null references streams (seq) on delete cascade,
    partition       integer not null,
    log_start_offset integer not null default 0,  -- the lowest offset in the log
    log_end_offset   integer not null default 0,  -- the offset the next record gets
    size_bytes       integer not null default 0,  -- encoded size of the records
    primary key (stream_id, partition)
) without rowid;

create table stream_configs (
    stream_id integer not null references streams (seq) on delete cascade,
    name      text    not null,
    value     text    not null,
    primary key (stream_id, name)
) without rowid;

-- One row per record batch. The header's fields are repeated as columns for
-- the ones queries search on; the rest stay in "data", which is the batch as
-- the wire format spells it out.
create table batches (
    stream_id     integer not null references streams (seq) on delete cascade,
    partition     integer not null,
    first_offset  integer not null,
    last_offset   integer not null,
    max_timestamp integer not null,
    size_bytes    integer not null,
    data          blob    not null,
    primary key (stream_id, partition, first_offset)
) without rowid;

create index batches_by_timestamp
    on batches (stream_id, partition, max_timestamp);

-- What a partition remembers about an idempotent producer.
create table producers (
    stream_id     integer not null references streams (seq) on delete cascade,
    partition     integer not null,
    producer_id   integer not null,
    epoch         integer not null,
    last_sequence integer not null,
    latest_offset integer not null,  -- where the producer's latest batch starts
    recent        blob    not null,  -- the producer's last batches, as JSON
    primary key (stream_id, partition, producer_id)
) without rowid;

-- The one row holds the next idempotent producer id.
create table producer_ids (
    id   integer primary key check (id = 1),
    next integer not null
);

create table groups (
    seq           integer primary key,
    name          text    not null unique,
    protocol_type text    not null default '',
    state         text    not null,
    detail        blob    not null,  -- the engine's own description of the group
    version       integer not null   -- bumped on every write, for compare-and-swap
);

create table group_offsets (
    group_id     integer not null references groups (seq) on delete cascade,
    stream_id    integer not null references streams (seq) on delete cascade,
    partition    integer not null,
    offset       integer not null,
    leader_epoch integer not null,  -- -1 when the group sent none
    metadata     text,              -- null when the group sent none
    committed_at integer not null,  -- milliseconds since the epoch
    primary key (group_id, stream_id, partition)
) without rowid;

-- Deleting a stream looks up its positions by stream, for which the primary
-- key would scan every group.
create index group_offsets_by_stream
    on group_offsets (stream_id, partition);

create table principals (
    name       text not null,
    mechanism  text not null,
    credential blob not null,
    primary key (name, mechanism)
) without rowid;
