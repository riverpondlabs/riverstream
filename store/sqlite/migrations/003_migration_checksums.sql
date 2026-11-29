-- A migration's bytes are part of the contract now: the checksum lets a
-- later build notice that a file it already applied has been edited, rather
-- than silently running a different schema than the one recorded.
alter table schema_migrations add column checksum text not null default '';
