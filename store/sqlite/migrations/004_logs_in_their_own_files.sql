-- A stream's log is a file of its own now, beside this database, so that
-- deleting a stream is removing a file. The logs are not moved into their
-- files: a database of an earlier version that holds a stream is refused at
-- open rather than split, and this drops the tables empty. A file is made for
-- a stream the first time its log is worked on.
drop table if exists batches;
drop table if exists producers;
drop table if exists stream_partitions;
