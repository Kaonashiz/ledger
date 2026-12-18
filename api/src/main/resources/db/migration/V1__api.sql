create table api.idempotency_keys (
    key          text primary key,
    request_hash text not null,
    status       int,
    body         jsonb,
    created_at   timestamptz not null default now()
);

create table api.transfer_requests (
    id          uuid primary key,
    source      text   not null,
    destination text   not null,
    amount      bigint not null,
    created_at  timestamptz not null default now()
);

create table api.webhook_subscriptions (
    id          uuid primary key,
    url         text   not null,
    secret      text   not null,
    event_types text[] not null,
    created_at  timestamptz not null default now()
);
