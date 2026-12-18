create table readmodel.processed_events (
    event_id     uuid primary key,
    processed_at timestamptz not null default now()
);

create table readmodel.accounts (
    id         text primary key,
    status     text   not null,
    balance    bigint not null default 0,
    updated_at timestamptz not null default now()
);

insert into readmodel.accounts (id, status, balance) values ('EXTERNAL', 'SYSTEM', 0), ('TRANSIT', 'SYSTEM', 0);

create table readmodel.entries (
    id          bigserial primary key,
    event_id    uuid   not null,
    transfer_id uuid,
    account_id  text   not null,
    amount      bigint not null,
    created_at  timestamptz not null
);
create index entries_account_idx on readmodel.entries (account_id, id);
create index entries_transfer_idx on readmodel.entries (transfer_id) where transfer_id is not null;

create table readmodel.transfers (
    id          uuid primary key,
    source      text   not null,
    destination text   not null,
    amount      bigint not null,
    status      text   not null,
    reason      text,
    created_at  timestamptz not null,
    updated_at  timestamptz not null default now()
);
create index transfers_status_idx on readmodel.transfers (status);
