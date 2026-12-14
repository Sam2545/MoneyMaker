-- Run once in the Supabase SQL editor (as the project owner) to create the MoneyMaker copy.
-- Before running, replace REPLACE_WITH_A_LONG_RANDOM_PASSWORD below; do not commit the real one.
--
-- Tables live in the private schema "moneymaker", which Supabase's auto-generated Data API does
-- not serve, with row-level security on. The mm_writer role can only insert rows: it cannot
-- read, change or delete anything, so a leaked mini .env exposes no data.
--
-- Every row is keyed by (source_uid, id): source_uid names the local SQLite database that sent
-- it, so a recreated or restored database, whose ids start over, cannot collide with rows
-- already here. Safe to rerun; it also upgrades tables made by the earlier id-only version.

create schema if not exists moneymaker;
revoke all on schema moneymaker from public, anon, authenticated;

create table if not exists moneymaker.opportunities (
    source_uid text not null,
    id bigint not null,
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
    close_received_at timestamptz,
    primary key (source_uid, id)
);
create index if not exists opportunities_started on moneymaker.opportunities (started_at);

create table if not exists moneymaker.paper_trades (
    source_uid text not null,
    id bigint not null,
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
    detail jsonb not null,
    primary key (source_uid, id)
);
create index if not exists paper_trades_started on moneymaker.paper_trades (started_at);

create table if not exists moneymaker.trades (like moneymaker.paper_trades including all);

create table if not exists moneymaker.status_log (
    source_uid text not null,
    recorded_at timestamptz not null,
    status text not null,
    primary key (source_uid, recorded_at)
);

alter table moneymaker.opportunities add column if not exists episode_uid text;
alter table moneymaker.opportunities add column if not exists session_uid text;
alter table moneymaker.opportunities add column if not exists end_reason text;
alter table moneymaker.opportunities add column if not exists censored smallint;
alter table moneymaker.opportunities add column if not exists horizon text;
alter table moneymaker.opportunities add column if not exists seconds_to_close double precision;
alter table moneymaker.opportunities add column if not exists open_cents double precision;
alter table moneymaker.opportunities add column if not exists open_contracts double precision;
alter table moneymaker.opportunities add column if not exists record_status text;
create unique index if not exists opportunities_uid on moneymaker.opportunities (episode_uid);
create index if not exists opportunities_horizon on moneymaker.opportunities (horizon, started_at);

create table if not exists moneymaker.collector_sessions (
    source_uid text not null,
    id bigint not null,
    session_uid text not null unique,
    started_at timestamptz not null,
    code_version text,
    config jsonb not null,
    primary key (source_uid, id)
);

create table if not exists moneymaker.collector_session_ends (
    source_uid text not null,
    id bigint not null,
    session_uid text not null unique,
    ended_at timestamptz not null,
    status text not null,
    ticks bigint,
    dropped bigint,
    primary key (source_uid, id)
);

-- Upgrades tables created before source_uid: adds the column and moves the primary key onto
-- (source_uid, <old key>). Only valid while they are empty, which they are until the first sync.
do $$
declare
    t text;
    k text;
begin
    foreach t in array array['opportunities', 'paper_trades', 'trades', 'status_log',
                             'collector_sessions', 'collector_session_ends'] loop
        if exists (select 1 from information_schema.tables
                   where table_schema = 'moneymaker' and table_name = t)
           and not exists (select 1 from information_schema.columns
                           where table_schema = 'moneymaker' and table_name = t
                             and column_name = 'source_uid') then
            k := case when t = 'status_log' then 'recorded_at' else 'id' end;
            execute format('alter table moneymaker.%I add column source_uid text not null', t);
            execute format('alter table moneymaker.%I drop constraint if exists %I', t,
                           t || '_pkey');
            execute format('alter table moneymaker.%I add primary key (source_uid, %I)', t, k);
        end if;
    end loop;
end $$;

do $$
begin
    if not exists (select 1 from pg_roles where rolname = 'mm_writer') then
        create role mm_writer login password 'REPLACE_WITH_A_LONG_RANDOM_PASSWORD';
    end if;
end $$;

grant usage on schema moneymaker to mm_writer;
grant insert on moneymaker.opportunities, moneymaker.paper_trades, moneymaker.trades,
    moneymaker.status_log, moneymaker.collector_sessions, moneymaker.collector_session_ends
    to mm_writer;

alter table moneymaker.opportunities enable row level security;
alter table moneymaker.paper_trades enable row level security;
alter table moneymaker.trades enable row level security;
alter table moneymaker.status_log enable row level security;
alter table moneymaker.collector_sessions enable row level security;
alter table moneymaker.collector_session_ends enable row level security;

drop policy if exists mm_writer_insert on moneymaker.opportunities;
create policy mm_writer_insert on moneymaker.opportunities for insert to mm_writer with check (true);
drop policy if exists mm_writer_insert on moneymaker.paper_trades;
create policy mm_writer_insert on moneymaker.paper_trades for insert to mm_writer with check (true);
drop policy if exists mm_writer_insert on moneymaker.trades;
create policy mm_writer_insert on moneymaker.trades for insert to mm_writer with check (true);
drop policy if exists mm_writer_insert on moneymaker.status_log;
create policy mm_writer_insert on moneymaker.status_log for insert to mm_writer with check (true);
drop policy if exists mm_writer_insert on moneymaker.collector_sessions;
create policy mm_writer_insert on moneymaker.collector_sessions for insert to mm_writer
    with check (true);
drop policy if exists mm_writer_insert on moneymaker.collector_session_ends;
create policy mm_writer_insert on moneymaker.collector_session_ends for insert to mm_writer
    with check (true);
