-- Apply after desktop_ai.sql, before the budget-aware Worker. Safe to re-run.
begin;
lock table public.desktop_ai_usage in share row exclusive mode;
alter table public.desktop_ai_usage add column if not exists billing_state text
  check (billing_state in ('reserved','metered','rejected','unmetered','unconfirmed'));

alter table public.desktop_ai_usage add column if not exists cache_write_tokens integer not null default 0 check (cache_write_tokens >= 0);

-- Independent of auth.users. Deleting an account must never refund provider spend.
-- An open interval also reserves funds in any subsequent UTC month it overlaps.
create table if not exists public.desktop_ai_budget_ledger (
  id uuid primary key,
  opened_at timestamptz not null,
  closed_at timestamptz check (closed_at >= opened_at),
  amount_usd numeric(15,9) not null check (amount_usd >= 0),
  legacy boolean not null default false
);
alter table public.desktop_ai_budget_ledger enable row level security;
revoke all on public.desktop_ai_budget_ledger from public, anon, authenticated, service_role;

-- The previous ASV Worker used tools-free text requests capped at 8,192 or
-- 2,048 output tokens. The highest eligible tier for this model was Fast:
-- $1.50/M input and $9.00/M output. Ignore caching for the conservative
-- opening balance. Unknown models require individual billing reconciliation.
-- Legacy rows have no completion time. Import even a prior-month start rather
-- than silently dropping a charge across midnight.
insert into public.desktop_ai_budget_ledger (id,opened_at,closed_at,amount_usd,legacy)
select u.id, u.created_at,
  case when u.status = 'complete' or (u.status = 'failed' and u.input_tokens > 0)
       then statement_timestamp() end,
  greatest(u.estimated_usd,
    case when u.model in ('gpt-5.4-mini','gpt-5.4-mini-2026-03-17')
      then (400000*1.50 + (case u.kind when 'chat' then 8192 else 2048 end)*9.00)/1000000
      else 60 end), true
from public.desktop_ai_usage u
where not exists (select 1 from public.desktop_ai_budget_ledger b where b.id = u.id)
on conflict (id) do nothing;

create or replace function public.desktop_ai_budget_trigger() returns trigger
language plpgsql security definer set search_path = pg_catalog, pg_temp as $$
declare
  stamp timestamptz;
  month_start timestamptz;
  out_limit integer;
  -- Standard tier, 30-minute cache writes, long-context rates.
  max_input constant integer := 922000;
  long_context boolean;
  used numeric;
  charge numeric;
  hold numeric;
begin
  -- Under READ COMMITTED the volatile trigger reads a fresh snapshot after
  -- waiting for the previous transaction. Refuse stale-snapshot isolation.
  if current_setting('transaction_isolation') <> 'read committed' then
    raise exception 'Unsupported reservation isolation' using errcode='PT503';
  end if;
  perform pg_advisory_xact_lock(19750924, 6000);
  stamp := clock_timestamp();
  if tg_op = 'INSERT' then
    if new.model <> 'gpt-6.2-sol' or new.status <> 'started' or new.billing_state is distinct from 'reserved' then
      raise exception 'Unsupported school AI billing configuration' using errcode='PT503';
    end if;
    new.created_at := stamp;
    out_limit := case new.kind when 'chat' then 8192 when 'candidate' then 2048 end;
    hold := (max_input * 5.00 + out_limit * 15.00) / 1000000;
    month_start := date_trunc('month',stamp at time zone 'UTC') at time zone 'UTC';
    select coalesce(sum(b.amount_usd), 0) into used from public.desktop_ai_budget_ledger b
      where b.closed_at is null or b.closed_at >= month_start;
    if used + hold > 60 then
      raise exception 'School AI monthly budget exhausted' using errcode='PT429';
    end if;
    insert into public.desktop_ai_budget_ledger(id,opened_at,amount_usd) values (new.id,stamp,hold);
    return new;
  end if;

  if old.status <> 'started' or new.status = 'started' then return new; end if;
  if old.model <> 'gpt-6.2-sol' then return new; end if;
  -- Only a confirmed pre-generation rejection releases the full reservation.
  if new.billing_state = 'rejected' and new.status = 'failed' then
    charge := 0;
  elsif new.billing_state = 'metered' and new.input_tokens between 1 and max_input
        and new.cached_tokens between 0 and new.input_tokens
        and new.cache_write_tokens between 0 and new.input_tokens - new.cached_tokens
        and new.output_tokens between 0 and (case new.kind when 'chat' then 8192 else 2048 end) then
    long_context := new.input_tokens > 272000;
    charge := (((new.input_tokens - new.cached_tokens - new.cache_write_tokens) * 2.00
                  + new.cached_tokens * 0.10 + new.cache_write_tokens * 2.50)
                 * (case when long_context then 2 else 1 end)
                + new.output_tokens * (case when long_context then 15.00 else 10.00 end)) / 1000000;
  elsif new.billing_state = 'unmetered' then
    -- A terminal response with no trustworthy token counts still costs up to
    -- the hold, but cannot start incurring new charges in a later month.
    update public.desktop_ai_budget_ledger set closed_at=stamp
      where id=old.id and not legacy and closed_at is null;
    return new;
  else
    new.billing_state := 'unconfirmed';
    return new;
  end if;
  update public.desktop_ai_budget_ledger set amount_usd=charge, closed_at=stamp
    where id=old.id and not legacy and closed_at is null and amount_usd >= charge;
  if not found then raise exception 'Missing school AI reservation' using errcode='PT503'; end if;
  new.estimated_usd := charge;
  return new;
end $$;

revoke all on function public.desktop_ai_budget_trigger() from public, anon, authenticated, service_role;
drop trigger if exists desktop_ai_budget_guard on public.desktop_ai_usage;
create trigger desktop_ai_budget_guard before insert or update of status on public.desktop_ai_usage
  for each row execute function public.desktop_ai_budget_trigger();

notify pgrst, 'reload schema';
commit;
