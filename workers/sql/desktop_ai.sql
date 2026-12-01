-- ASV desktop school AI. Apply before the Worker. Re-running preserves data.
begin;

create table if not exists public.desktop_ai_students (
  user_id uuid primary key references auth.users(id) on delete cascade
);

create table if not exists public.desktop_ai_settings (
  user_id uuid primary key references auth.users(id) on delete cascade,
  mode text not null check (mode in ('auto','review','off')),
  revision uuid not null default gen_random_uuid()
);

-- No transcript or account credential is stored. One row per upstream attempt.
create table if not exists public.desktop_ai_usage (
  id uuid primary key default gen_random_uuid(),
  user_id uuid not null references auth.users(id) on delete cascade,
  turn_id uuid not null,
  kind text not null check (kind in ('chat','candidate')),
  model text not null,
  status text not null check (status in ('started','complete','failed')),
  input_tokens integer not null default 0 check (input_tokens >= 0),
  cached_tokens integer not null default 0 check (cached_tokens between 0 and input_tokens),
  output_tokens integer not null default 0 check (output_tokens >= 0),
  estimated_usd numeric(15,9) not null default 0 check (estimated_usd >= 0),
  -- On completed and shareable school turns only.
  receipt_hash text,
  settings_revision uuid,
  created_at timestamptz not null default now()
);
create index if not exists desktop_ai_usage_date_idx on public.desktop_ai_usage(created_at);
create unique index if not exists desktop_ai_chat_turn_idx on public.desktop_ai_usage(user_id,turn_id)
  where kind = 'chat' and status <> 'failed';

create table if not exists public.desktop_ai_qa (
  id uuid primary key default gen_random_uuid(),
  owner_id uuid not null references auth.users(id) on delete cascade,
  turn_id uuid not null,
  serial text not null check (serial ~ '^[AB][0-9]{2}-[0-9]{3}$'),
  source text not null check (source in ('school','personal')),
  status text not null check (status in ('generating','pending','published','none')),
  question text,
  answer text,
  lease uuid,
  started_at timestamptz not null default now(),
  published_at timestamptz,
  unique(owner_id,turn_id),
  check ((status in ('published','pending') and char_length(question) between 1 and 120
          and question is not null and char_length(answer) between 1 and 360 and answer is not null)
         or (status in ('generating','none') and question is null and answer is null))
);

create or replace function public.desktop_ai_question_key(q text) returns text
language sql immutable strict parallel safe set search_path = pg_catalog
as $$ select regexp_replace(lower(btrim(q)), '[[:space:]?？。.!！]+', '', 'g') $$;

create unique index if not exists desktop_ai_published_question_idx
  on public.desktop_ai_qa(serial,public.desktop_ai_question_key(question)) where status='published';
create index if not exists desktop_ai_published_serial_idx
  on public.desktop_ai_qa(serial,published_at,id) where status='published';

alter table public.desktop_ai_students enable row level security;
alter table public.desktop_ai_settings enable row level security;
alter table public.desktop_ai_usage enable row level security;
alter table public.desktop_ai_qa enable row level security;

revoke all on public.desktop_ai_students, public.desktop_ai_settings, public.desktop_ai_usage, public.desktop_ai_qa from public, anon, authenticated;
grant select,insert,update,delete on public.desktop_ai_students, public.desktop_ai_settings, public.desktop_ai_usage, public.desktop_ai_qa to service_role;

create or replace function public.desktop_ai_set_mode(p_user uuid,p_mode text)
returns jsonb language plpgsql set search_path=public,pg_temp as $$
begin
  perform pg_advisory_xact_lock(hashtextextended(p_user::text,0));
  insert into desktop_ai_settings(user_id,mode) values (p_user,p_mode)
    on conflict (user_id) do update set mode=excluded.mode,revision=gen_random_uuid()
    where desktop_ai_settings.mode<>excluded.mode;
  if p_mode='off' then
    update desktop_ai_qa set status='none',question=null,answer=null,lease=null
      where owner_id=p_user and status in ('generating','pending');
  end if;
  return jsonb_build_object('mode',p_mode);
end $$;

create or replace function public.desktop_ai_candidate_result(r public.desktop_ai_qa)
returns jsonb language sql stable set search_path=public,pg_temp as $$
  select case when r.status in ('pending','published') then
    jsonb_build_object('status',r.status,'item',jsonb_build_object('id',r.id,'question',r.question,'answer',r.answer))
    else jsonb_build_object('status','none') end
$$;

create or replace function public.desktop_ai_begin_candidate(p_user uuid,p_turn uuid,p_source text,p_serial text,p_revision uuid)
returns jsonb language plpgsql set search_path=public,pg_temp as $$
declare
  r desktop_ai_qa;
begin
  perform pg_advisory_xact_lock(hashtextextended(p_user::text,0));
  if not exists(select from desktop_ai_settings where user_id=p_user and mode<>'off' and revision=p_revision) then
    return jsonb_build_object('status','none');
  end if;
  select * into r from desktop_ai_qa where owner_id=p_user and turn_id=p_turn for update;
  if found then
    if r.source<>p_source or r.serial<>p_serial then
      raise exception 'turn conflict' using errcode='22023';
    end if;
    if r.status<>'generating' then return desktop_ai_candidate_result(r); end if;
    if r.started_at > now()-interval '3 minutes' then return jsonb_build_object('status','busy'); end if;
    update desktop_ai_qa set started_at=now(),lease=gen_random_uuid() where id=r.id returning * into r;
  else
    insert into desktop_ai_qa(owner_id,turn_id,serial,source,status,lease)
      values(p_user,p_turn,p_serial,p_source,'generating',gen_random_uuid()) returning * into r;
  end if;
  return jsonb_build_object('status','generate','lease',r.lease);
end $$;

create or replace function public.desktop_ai_finish_candidate(p_user uuid,p_turn uuid,p_lease uuid,p_revision uuid,p_question text,p_answer text)
returns jsonb language plpgsql set search_path=public,pg_temp as $$
declare
  r desktop_ai_qa;
  current_mode text;
  new_status text := 'none';
begin
  perform pg_advisory_xact_lock(hashtextextended(p_user::text,0));
  select * into r from desktop_ai_qa where owner_id=p_user and turn_id=p_turn for update;
  if not found then return jsonb_build_object('status','none'); end if;
  if r.status<>'generating' or r.lease is distinct from p_lease then return desktop_ai_candidate_result(r); end if;
  select mode into current_mode from desktop_ai_settings where user_id=p_user and revision=p_revision;
  if current_mode in ('auto','review') and p_question is not null and p_answer is not null then
    perform pg_advisory_xact_lock(hashtextextended(r.serial || desktop_ai_question_key(p_question),1));
    if not exists(select from desktop_ai_qa where serial=r.serial and status='published' and desktop_ai_question_key(question)=desktop_ai_question_key(p_question)) then
      new_status := case when r.source='school' and current_mode='auto' then 'published' else 'pending' end;
    end if;
  end if;
  update desktop_ai_qa set status=new_status,lease=null,
    question=case when new_status<>'none' then p_question end,
    answer=case when new_status<>'none' then p_answer end,
    published_at=case when new_status='published' then now() end
    where id=r.id returning * into r;
  return desktop_ai_candidate_result(r);
end $$;

create or replace function public.desktop_ai_decide(p_user uuid,p_id uuid,p_action text,p_admin boolean)
returns jsonb language plpgsql set search_path=public,pg_temp as $$
declare
  r desktop_ai_qa;
  owner uuid;
  new_status text;
begin
  select owner_id into owner from desktop_ai_qa where id=p_id;
  if owner is null or (owner<>p_user and not (p_admin and p_action='withdraw')) then
    return jsonb_build_object('status','missing');
  end if;
  perform pg_advisory_xact_lock(hashtextextended(owner::text,0));
  select * into r from desktop_ai_qa where id=p_id for update;
  if p_action='approve' and r.status='pending' and exists(select from desktop_ai_settings where user_id=p_user and mode<>'off') then
    perform pg_advisory_xact_lock(hashtextextended(r.serial || desktop_ai_question_key(r.question),1));
    new_status := case when exists(select from desktop_ai_qa where serial=r.serial and status='published' and desktop_ai_question_key(question)=desktop_ai_question_key(r.question)) then 'none' else 'published' end;
  elsif (p_action='dismiss' and r.status='pending') or (p_action='withdraw' and r.status='published') then
    new_status := 'none';
  else
    return desktop_ai_candidate_result(r);
  end if;
  update desktop_ai_qa set status=new_status,
    question=case when new_status='published' then question end,
    answer=case when new_status='published' then answer end,
    published_at=case when new_status='published' then now() end
    where id=p_id returning * into r;
  return desktop_ai_candidate_result(r);
end $$;

revoke execute on function public.desktop_ai_set_mode(uuid,text),public.desktop_ai_candidate_result(public.desktop_ai_qa),
  public.desktop_ai_begin_candidate(uuid,uuid,text,text,uuid),public.desktop_ai_finish_candidate(uuid,uuid,uuid,uuid,text,text),
  public.desktop_ai_decide(uuid,uuid,text,boolean),public.desktop_ai_question_key(text) from public,anon,authenticated;
grant execute on function public.desktop_ai_set_mode(uuid,text),public.desktop_ai_candidate_result(public.desktop_ai_qa),
  public.desktop_ai_begin_candidate(uuid,uuid,text,text,uuid),public.desktop_ai_finish_candidate(uuid,uuid,uuid,uuid,text,text),
  public.desktop_ai_decide(uuid,uuid,text,boolean),public.desktop_ai_question_key(text) to service_role;
commit;
