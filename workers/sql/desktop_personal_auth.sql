-- Apply before desktop_ai.sql. Personal ChatGPT publishers are independent of school accounts.
begin;
create table if not exists public.desktop_ai_personal_actors (
  id uuid primary key default gen_random_uuid(),
  identity_hash text not null unique check (identity_hash ~ '^[0-9a-f]{64}$')
);
create table if not exists public.desktop_ai_personal_keys (
  key_hash text primary key check (key_hash ~ '^[0-9a-f]{64}$'),
  actor_id uuid not null references public.desktop_ai_personal_actors(id) on delete cascade
);
alter table public.desktop_ai_personal_actors enable row level security;
alter table public.desktop_ai_personal_keys enable row level security;
revoke all on public.desktop_ai_personal_actors, public.desktop_ai_personal_keys from public,anon,authenticated;
grant select,insert on public.desktop_ai_personal_actors, public.desktop_ai_personal_keys to service_role;

create or replace function public.desktop_ai_activate_personal(p_identity_hash text, p_key_hash text)
returns boolean language plpgsql set search_path=pg_catalog,pg_temp as $$
declare
  actor uuid;
  bound_identity text;
begin
  perform pg_advisory_xact_lock(hashtextextended(p_key_hash,8));
  select a.identity_hash into bound_identity from public.desktop_ai_personal_keys k
    join public.desktop_ai_personal_actors a on a.id=k.actor_id where k.key_hash=p_key_hash;
  if found then return bound_identity=p_identity_hash; end if;
  insert into public.desktop_ai_personal_actors(identity_hash) values (p_identity_hash)
    on conflict (identity_hash) do nothing;
  select id into strict actor from public.desktop_ai_personal_actors where identity_hash=p_identity_hash;
  insert into public.desktop_ai_personal_keys(key_hash,actor_id) values (p_key_hash,actor);
  return true;
end $$;
revoke all on function public.desktop_ai_activate_personal(text,text) from public,anon,authenticated;
grant execute on function public.desktop_ai_activate_personal(text,text) to service_role;
notify pgrst,'reload schema';
commit;
