-- Events waiting to be sent, written in the same transaction as the change they announce.
create table outbox (
    position    bigint generated always as identity primary key,
    topic       varchar(100) not null,
    message_key varchar(100) not null,
    payload     text         not null,
    created_at  timestamptz  not null default now(),
    sent_at     timestamptz
);

create index outbox_pending on outbox (position) where sent_at is null;
