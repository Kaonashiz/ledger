create schema api;
create table api.webhook_subscriptions (
    id          uuid primary key,
    url         text   not null,
    secret      text   not null,
    event_types text[] not null,
    created_at  timestamptz not null default now()
);
