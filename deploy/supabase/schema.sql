-- Run once in the Supabase SQL editor (as the project owner) to create the MoneyMaker copy.
-- Before running, replace REPLACE_WITH_A_LONG_RANDOM_PASSWORD below; do not commit the real one.
--
-- Tables live in the private schema "moneymaker", which Supabase's auto-generated Data API does
-- not serve, with row-level security on. The mm_writer role can only insert rows: it cannot
-- read, change or delete anything, so a leaked mini .env exposes no data.

create schema if not exists moneymaker;
revoke all on schema moneymaker from public, anon, authenticated;

create table if not exists moneymaker.opportunities (
    id bigint primary key,
    kalshi_id text not null,
    pm_id text not null,
    label text not null,
    asset text,
    template text,
    started_at timestamptz not null,
    ended_at timestamptz not null,
    duration_s double precision not null,
    max_cents_per_contract double precision not null,
    max_contracts double precision not null,
    max_net double precision not null,
    capital_at_max double precision not null,
    annualized_at_max double precision,
    updates integer not null,
    open_leg text,
    open_exchange_at timestamptz,
    open_received_at timestamptz,
    other_exchange_at timestamptz,
    other_received_at timestamptz,
    close_leg text,
    close_exchange_at timestamptz,
    close_received_at timestamptz
);
create index if not exists opportunities_started on moneymaker.opportunities (started_at);

create table if not exists moneymaker.paper_trades (
    id bigint primary key,
    started_at timestamptz not null,
    kalshi_id text not null,
    pm_id text not null,
    label text not null,
    status text not null,
    reason text,
    planned double precision not null,
    expected_net double precision not null,
    locked_net double precision not null,
    realized_loss double precision not null,
    unhedged double precision not null,
    detail jsonb not null
);
create index if not exists paper_trades_started on moneymaker.paper_trades (started_at);

create table if not exists moneymaker.trades (like moneymaker.paper_trades including all);

create table if not exists moneymaker.status_log (
    recorded_at timestamptz primary key,
    status text not null
);

do $$
begin
    if not exists (select 1 from pg_roles where rolname = 'mm_writer') then
        create role mm_writer login password 'REPLACE_WITH_A_LONG_RANDOM_PASSWORD';
    end if;
end $$;

grant usage on schema moneymaker to mm_writer;
grant insert on moneymaker.opportunities, moneymaker.paper_trades, moneymaker.trades,
    moneymaker.status_log to mm_writer;

alter table moneymaker.opportunities enable row level security;
alter table moneymaker.paper_trades enable row level security;
alter table moneymaker.trades enable row level security;
alter table moneymaker.status_log enable row level security;

drop policy if exists mm_writer_insert on moneymaker.opportunities;
create policy mm_writer_insert on moneymaker.opportunities for insert to mm_writer with check (true);
drop policy if exists mm_writer_insert on moneymaker.paper_trades;
create policy mm_writer_insert on moneymaker.paper_trades for insert to mm_writer with check (true);
drop policy if exists mm_writer_insert on moneymaker.trades;
create policy mm_writer_insert on moneymaker.trades for insert to mm_writer with check (true);
drop policy if exists mm_writer_insert on moneymaker.status_log;
create policy mm_writer_insert on moneymaker.status_log for insert to mm_writer with check (true);
