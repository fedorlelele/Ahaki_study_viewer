-- ASV desktop school AI. Apply before the Worker. Re-running preserves data.
begin;

-- Retained for upgrades from the roster-based release; eligibility now uses verified email.
create table if not exists public.desktop_ai_students (
  user_id uuid primary key references auth.users(id) on delete cascade
);

create table if not exists public.desktop_ai_settings (
  user_id uuid primary key references auth.users(id) on delete cascade,
  mode text check (mode in ('auto','review','off')),
  revision uuid not null default gen_random_uuid()
);

-- Older versions confirmed only the school preference. Personal sharing requires
-- its own confirmation even when school sharing already uses automatic enrollment.
alter table public.desktop_ai_settings
  alter column mode drop not null,
  add column if not exists personal_mode text check (personal_mode in ('auto','review','off')),
  add column if not exists personal_revision uuid,
  add column if not exists school_web boolean,
  add column if not exists school_auto_consent boolean not null default false,
  add column if not exists personal_web boolean,
  add column if not exists preferred_provider text not null default 'school'
    check (preferred_provider in ('school','personal'));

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
alter table public.desktop_ai_usage add column if not exists web_share_revision uuid;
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
-- A personal draft created by an older client must always be previewed.
alter table public.desktop_ai_qa
  add column if not exists personal_per_settings boolean not null default false,
  add column if not exists web_share_revision uuid;
-- External ChatGPT authors are identified independently of school email accounts.
alter table public.desktop_ai_qa
  alter column owner_id drop not null,
  add column if not exists personal_actor_id uuid references public.desktop_ai_personal_actors(id) on delete cascade;
do $$ begin
  if not exists (select from pg_constraint where conrelid='public.desktop_ai_qa'::regclass and conname='desktop_ai_one_author') then
    alter table public.desktop_ai_qa add constraint desktop_ai_one_author
      check ((owner_id is not null and personal_actor_id is null) or (owner_id is null and personal_actor_id is not null and source='personal'));
  end if;
end $$;
create unique index if not exists desktop_ai_personal_turn_idx on public.desktop_ai_qa(personal_actor_id,turn_id);
create index if not exists desktop_ai_personal_started_idx on public.desktop_ai_qa(personal_actor_id,started_at)
  where personal_actor_id is not null;
create table if not exists public.desktop_ai_personal_settings (
  actor_id uuid primary key references public.desktop_ai_personal_actors(id) on delete cascade,
  personal_mode text not null check (personal_mode in ('auto','review','off')),
  personal_web boolean not null, personal_revision uuid not null default gen_random_uuid()
);
alter table public.desktop_ai_personal_settings enable row level security;
revoke all on public.desktop_ai_personal_settings from public, anon, authenticated;
grant select,insert,update,delete on public.desktop_ai_personal_settings to service_role;

-- No backfill: existing published posts, pending drafts and receipts remain desktop-only.
create index if not exists desktop_ai_web_published_idx on public.desktop_ai_qa(serial,published_at,id)
  where status='published' and web_share_revision is not null;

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

create or replace function public.desktop_ai_set_provider_mode(p_user uuid,p_source text,p_mode text,p_web_share boolean)
returns jsonb language plpgsql set search_path=public,pg_temp as $$
declare
  s desktop_ai_settings;
  changed boolean;
begin
  if p_mode is null or p_mode not in ('auto','review','off') or p_source is null or p_source not in ('school','personal') then
    raise exception 'invalid sharing settings' using errcode='22023';
  end if;
  perform pg_advisory_xact_lock(hashtextextended(p_user::text,0));
  if p_web_share is true and p_mode='off' then
    raise exception 'Sharing is off' using errcode='22023';
  end if;
  if p_source='personal' then
    insert into desktop_ai_settings(user_id,personal_mode,personal_revision,personal_web)
      values (p_user,p_mode,gen_random_uuid(),p_web_share)
      on conflict (user_id) do update set personal_mode=excluded.personal_mode,personal_revision=excluded.personal_revision,
        personal_web=excluded.personal_web
      where desktop_ai_settings.personal_mode is distinct from excluded.personal_mode
        or (p_web_share is not null and desktop_ai_settings.personal_web is distinct from p_web_share);
  else
    insert into desktop_ai_settings(user_id,mode,school_web) values (p_user,p_mode,p_web_share)
      on conflict (user_id) do update set mode=excluded.mode,revision=gen_random_uuid(),school_web=excluded.school_web,school_auto_consent=false
      where desktop_ai_settings.mode is distinct from excluded.mode
        or (p_web_share is not null and desktop_ai_settings.school_web is distinct from p_web_share);
  end if;
  changed := found;
  select * into s from desktop_ai_settings where user_id=p_user;
  if changed or p_mode='off' then
    -- Tombstone in-flight turns from a previous revision. A delayed retry for
    -- that turn cannot acquire a fresh lease and publish under a later setting.
    update desktop_ai_qa set status='none',question=null,answer=null,lease=null
      where owner_id=p_user and (status='generating' or (p_mode='off' and status='pending'))
        and (source=p_source or (p_source='school' and source='personal' and s.personal_mode is null));
  end if;
  if changed then
    -- A pending draft can lose its Web audience but cannot acquire it later.
    update desktop_ai_qa set web_share_revision=null
      where owner_id=p_user and source=p_source and status='pending' and web_share_revision is not null;
  end if;
  return jsonb_build_object('mode',s.mode,'school_auto_consent',s.school_auto_consent,'personal_mode',s.personal_mode,'school_revision',s.revision,
    'personal_revision',s.personal_revision,'school_web',s.school_web,'personal_web',s.personal_web);
end $$;

-- A historical 'auto' preference is not consent to making registration a condition of API use.
create or replace function public.desktop_ai_school_terms(p_user uuid,p_accept boolean,p_web_share boolean)
returns jsonb language plpgsql set search_path=public,pg_temp as $$
declare
  old_consent boolean;
  result jsonb;
  current_revision uuid;
begin
  if p_accept is null or p_web_share is null or (p_web_share and not p_accept) then
    raise exception 'invalid school consent' using errcode='22023';
  end if;
  perform pg_advisory_xact_lock(hashtextextended(p_user::text,0));
  select school_auto_consent into old_consent from desktop_ai_settings where user_id=p_user;
  result := desktop_ai_set_provider_mode(p_user,'school',case when p_accept then 'auto' else 'off' end,p_web_share);
  update desktop_ai_settings set school_auto_consent=p_accept,
    revision=case when old_consent is distinct from p_accept then gen_random_uuid() else revision end
    where user_id=p_user returning revision into current_revision;
  if old_consent is distinct from p_accept then
    update desktop_ai_qa set status='none',question=null,answer=null,lease=null where owner_id=p_user and source='school' and status='generating';
    update desktop_ai_qa set web_share_revision=null where owner_id=p_user and source='school' and status='pending';
  end if;
  return result || jsonb_build_object('school_auto_consent',p_accept,'school_revision',current_revision);
end $$;

-- Make charging for a new-policy school question atomic with checking the terms revision.
-- Pre-migration receipts and historical ledger imports do not carry this marker on insertion.
create or replace function public.desktop_ai_check_chat_consent() returns trigger language plpgsql set search_path=public,pg_temp as $$
begin
  if new.kind='chat' and new.status='started' and new.settings_revision is not null then
    perform pg_advisory_xact_lock(hashtextextended(new.user_id::text,0));
    if not exists(select from desktop_ai_settings where user_id=new.user_id and mode='auto' and school_auto_consent and revision=new.settings_revision) then
      raise exception 'school auto-registration consent changed' using errcode='PT403';
    end if;
  end if;
  return new;
end $$;
revoke execute on function public.desktop_ai_check_chat_consent() from public,anon,authenticated;
drop trigger if exists desktop_ai_check_chat_consent on public.desktop_ai_usage;
create trigger desktop_ai_check_chat_consent before insert on public.desktop_ai_usage
  for each row execute function public.desktop_ai_check_chat_consent();

-- A legacy client cannot expand the audience. A change of mode requires a new
-- Web confirmation, while re-saving the same old mode preserves the existing choice.
create or replace function public.desktop_ai_set_provider_mode(p_user uuid,p_source text,p_mode text)
returns jsonb language sql set search_path=public,pg_temp as $$
  select desktop_ai_set_provider_mode(p_user,p_source,p_mode,null)
$$;

create or replace function public.desktop_ai_set_mode(p_user uuid,p_mode text)
returns jsonb language sql set search_path=public,pg_temp as $$
  select desktop_ai_set_provider_mode(p_user,'school',p_mode)
$$;

-- Switch which account answers without granting or changing publication consent.
create or replace function public.desktop_ai_set_provider(p_user uuid,p_provider text)
returns jsonb language sql set search_path=public,pg_temp as $$
  insert into desktop_ai_settings(user_id,preferred_provider) values (p_user,p_provider)
    on conflict (user_id) do update set preferred_provider=excluded.preferred_provider
    returning jsonb_build_object('preferred_provider',preferred_provider)
$$;

-- A legacy personal request was explicitly selected by its author for preview.
-- It follows the old school-level opt-out until a personal setting exists.
create or replace function public.desktop_ai_consent(p_user uuid,p_source text,p_personal_per_settings boolean)
returns table(mode text,revision uuid) language sql stable set search_path=public,pg_temp as $$
  select case when use_personal then s.personal_mode else s.mode end,
         case when use_personal then s.personal_revision else s.revision end
    from desktop_ai_settings s
    cross join lateral (select p_source='personal' and (p_personal_per_settings or s.personal_mode is not null) as use_personal) choice
    where s.user_id=p_user
$$;

create or replace function public.desktop_ai_candidate_result(r public.desktop_ai_qa)
returns jsonb language sql stable set search_path=public,pg_temp as $$
  select case when r.status in ('pending','published') then
    jsonb_build_object('status',r.status,'item',jsonb_build_object('id',r.id,'question',r.question,'answer',r.answer,
      'web_share',r.web_share_revision is not null,'web_share_revision',r.web_share_revision))
    else jsonb_build_object('status','none') end
$$;

create or replace function public.desktop_ai_begin_candidate(p_user uuid,p_turn uuid,p_source text,p_serial text,p_revision uuid,p_personal_per_settings boolean,p_web_share_revision uuid)
returns jsonb language plpgsql set search_path=public,pg_temp as $$
declare
  r desktop_ai_qa;
  web_revision uuid;
begin
  perform pg_advisory_xact_lock(hashtextextended(p_user::text,0));
  if not exists(select from desktop_ai_consent(p_user,p_source,p_personal_per_settings) where mode<>'off' and revision=p_revision) then
    return jsonb_build_object('status','none');
  end if;
  if p_web_share_revision=p_revision and exists (
    select from desktop_ai_settings s where s.user_id=p_user and
      ((p_source='personal' and p_personal_per_settings and s.personal_web and s.personal_revision=p_revision)
       or (p_source='school' and s.school_web and s.revision=p_revision and exists (
         select from desktop_ai_usage u where u.user_id=p_user and u.turn_id=p_turn and u.kind='chat'
           and u.status='complete' and u.settings_revision=p_revision and u.web_share_revision=p_revision))))
  then web_revision := p_revision; end if;
  select * into r from desktop_ai_qa where owner_id=p_user and turn_id=p_turn for update;
  if found then
    if r.source<>p_source or r.serial<>p_serial or r.personal_per_settings<>p_personal_per_settings then
      raise exception 'turn conflict' using errcode='22023';
    end if;
    if r.status<>'generating' then return desktop_ai_candidate_result(r); end if;
    if r.started_at > now()-interval '3 minutes' then return jsonb_build_object('status','busy'); end if;
    update desktop_ai_qa set started_at=now(),lease=gen_random_uuid(),
      web_share_revision=case when r.web_share_revision=web_revision then web_revision end
      where id=r.id returning * into r;
  else
    insert into desktop_ai_qa(owner_id,turn_id,serial,source,status,lease,personal_per_settings,web_share_revision)
      values(p_user,p_turn,p_serial,p_source,'generating',gen_random_uuid(),p_personal_per_settings,web_revision) returning * into r;
  end if;
  return jsonb_build_object('status','generate','lease',r.lease);
end $$;

create or replace function public.desktop_ai_begin_candidate(p_user uuid,p_turn uuid,p_source text,p_serial text,p_revision uuid,p_personal_per_settings boolean)
returns jsonb language sql set search_path=public,pg_temp as $$
  select desktop_ai_begin_candidate(p_user,p_turn,p_source,p_serial,p_revision,p_personal_per_settings,null)
$$;

-- Keep the old signature live during the Worker deployment. Personal proposals
-- made through it always take the per-turn preview path.
create or replace function public.desktop_ai_begin_candidate(p_user uuid,p_turn uuid,p_source text,p_serial text,p_revision uuid)
returns jsonb language sql set search_path=public,pg_temp as $$
  select desktop_ai_begin_candidate(p_user,p_turn,p_source,p_serial,p_revision,false)
$$;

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
  select mode into current_mode from desktop_ai_consent(p_user,r.source,r.personal_per_settings) where revision=p_revision;
  if current_mode in ('auto','review') and p_question is not null and p_answer is not null then
    perform pg_advisory_xact_lock(hashtextextended(r.serial || desktop_ai_question_key(p_question),1));
    if not exists(select from desktop_ai_qa where serial=r.serial and status='published' and desktop_ai_question_key(question)=desktop_ai_question_key(p_question)) then
      new_status := case when current_mode='auto' and (r.source='school' or r.personal_per_settings) then 'published' else 'pending' end;
    end if;
  end if;
  update desktop_ai_qa set status=new_status,lease=null,
    question=case when new_status<>'none' then p_question end,
    answer=case when new_status<>'none' then p_answer end,
    published_at=case when new_status='published' then now() end
    where id=r.id returning * into r;
  return desktop_ai_candidate_result(r);
end $$;

create or replace function public.desktop_ai_decide(p_user uuid,p_id uuid,p_action text,p_admin boolean,p_web_share_revision uuid)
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
  if p_action='approve' and r.status='pending' and exists(select from desktop_ai_consent(p_user,r.source,r.personal_per_settings) where mode<>'off') then
    perform pg_advisory_xact_lock(hashtextextended(r.serial || desktop_ai_question_key(r.question),1));
    new_status := case when exists(select from desktop_ai_qa where serial=r.serial and status='published' and desktop_ai_question_key(question)=desktop_ai_question_key(r.question)) then 'none' else 'published' end;
  elsif (p_action='dismiss' and r.status='pending') or (p_action='withdraw' and r.status='published') then
    new_status := 'none';
  else
    return desktop_ai_candidate_result(r);
  end if;
  update desktop_ai_qa set status=new_status,
    web_share_revision=case when new_status='published' and r.web_share_revision=p_web_share_revision
      and exists(select from desktop_ai_settings s where s.user_id=owner and
        ((r.source='school' and s.school_web and s.revision=p_web_share_revision)
         or (r.source='personal' and s.personal_web and s.personal_revision=p_web_share_revision)))
      then r.web_share_revision end,
    question=case when new_status='published' then question end,
    answer=case when new_status='published' then answer end,
    published_at=case when new_status='published' then now() end
    where id=p_id returning * into r;
  return desktop_ai_candidate_result(r);
end $$;

create or replace function public.desktop_ai_decide(p_user uuid,p_id uuid,p_action text,p_admin boolean)
returns jsonb language sql set search_path=public,pg_temp as $$
  select desktop_ai_decide(p_user,p_id,p_action,p_admin,null)
$$;

create or replace function public.desktop_ai_set_personal_sharing(p_actor uuid,p_mode text,p_web boolean)
returns jsonb language plpgsql set search_path=public,pg_temp as $$
declare s desktop_ai_personal_settings;
begin
  if p_mode is null or p_mode not in ('auto','review','off') or p_web is null or (p_web and p_mode='off') then
    raise exception 'invalid personal sharing mode' using errcode='22023';
  end if;
  perform pg_advisory_xact_lock(hashtextextended(p_actor::text,2));
  insert into desktop_ai_personal_settings(actor_id,personal_mode,personal_web) values (p_actor,p_mode,p_web)
    on conflict (actor_id) do update set personal_mode=p_mode,personal_web=p_web,personal_revision=gen_random_uuid()
    where (desktop_ai_personal_settings.personal_mode,desktop_ai_personal_settings.personal_web) is distinct from (p_mode,p_web);
  if found then
    if p_mode='off' then
      update desktop_ai_qa set status='none',question=null,answer=null,web_share_revision=null where personal_actor_id=p_actor and status='pending';
    else
      update desktop_ai_qa set web_share_revision=null where personal_actor_id=p_actor and status='pending';
    end if;
  end if;
  select * into strict s from desktop_ai_personal_settings where actor_id=p_actor;
  return to_jsonb(s) - 'actor_id';
end $$;

-- Accept only a short Q&A from a verified personal contributor. No school funds or transcript are involved.
create or replace function public.desktop_ai_personal_submit(p_actor uuid,p_turn uuid,p_serial text,p_revision uuid,p_web_revision uuid,p_question text,p_answer text)
returns jsonb language plpgsql set search_path=public,pg_temp as $$
declare
  s desktop_ai_personal_settings;
  r desktop_ai_qa;
  publish_status text;
begin
  perform pg_advisory_xact_lock(hashtextextended(p_actor::text,2));
  select * into s from desktop_ai_personal_settings where actor_id=p_actor;
  if not found or s.personal_mode='off' or s.personal_revision is distinct from p_revision then
    return jsonb_build_object('status','none');
  end if;
  select * into r from desktop_ai_qa where personal_actor_id=p_actor and turn_id=p_turn;
  if found then
    if r.serial <> p_serial then return jsonb_build_object('status','conflict'); end if;
    return desktop_ai_candidate_result(r);
  end if;
  if (select count(*) from desktop_ai_qa where personal_actor_id=p_actor and started_at>now()-interval '1 minute') >= 20 then
    return jsonb_build_object('status','rate_limited');
  end if;
  perform pg_advisory_xact_lock(hashtextextended(p_serial || desktop_ai_question_key(p_question),1));
  if exists(select from desktop_ai_qa where serial=p_serial and status='published' and desktop_ai_question_key(question)=desktop_ai_question_key(p_question)) then
    publish_status := 'none';
  else
    publish_status := case when s.personal_mode='auto' then 'published' else 'pending' end;
  end if;
  insert into desktop_ai_qa(personal_actor_id,turn_id,serial,source,status,question,answer,published_at,web_share_revision)
    values(p_actor,p_turn,p_serial,'personal',publish_status,
      case when publish_status<>'none' then p_question end,case when publish_status<>'none' then p_answer end,
      case when publish_status='published' then now() end,
      case when publish_status<>'none' and s.personal_web and p_web_revision=p_revision then p_revision end)
    returning * into r;
  return desktop_ai_candidate_result(r);
end $$;

create or replace function public.desktop_ai_personal_decide(p_actor uuid,p_id uuid,p_action text,p_web_revision uuid,p_admin boolean)
returns jsonb language plpgsql set search_path=public,pg_temp as $$
declare
  r desktop_ai_qa;
  author uuid;
  s desktop_ai_personal_settings;
  next_status text;
begin
  select personal_actor_id into author from desktop_ai_qa where id=p_id;
  if author is null or (author is distinct from p_actor and not (p_admin and p_action='withdraw')) then
    return jsonb_build_object('status','missing');
  end if;
  perform pg_advisory_xact_lock(hashtextextended(author::text,2));
  select * into r from desktop_ai_qa where id=p_id for update;
  select * into s from desktop_ai_personal_settings where actor_id=author;
  if p_action='approve' and r.status='pending' and s.personal_mode<>'off' then
    perform pg_advisory_xact_lock(hashtextextended(r.serial || desktop_ai_question_key(r.question),1));
    next_status := case when exists(select from desktop_ai_qa where serial=r.serial and status='published' and desktop_ai_question_key(question)=desktop_ai_question_key(r.question)) then 'none' else 'published' end;
  elsif (p_action='dismiss' and r.status='pending') or (p_action='withdraw' and r.status='published') then
    next_status := 'none';
  else
    return desktop_ai_candidate_result(r);
  end if;
  update desktop_ai_qa set status=next_status,
    question=case when next_status='published' then question end,answer=case when next_status='published' then answer end,
    published_at=case when next_status='published' then now() end,
    web_share_revision=case when next_status='published' and s.personal_web and s.personal_revision=p_web_revision
      and r.web_share_revision=p_web_revision then p_web_revision end
    where id=p_id returning * into r;
  return desktop_ai_candidate_result(r);
end $$;

revoke execute on function public.desktop_ai_school_terms(uuid,boolean,boolean),public.desktop_ai_set_personal_sharing(uuid,text,boolean),
  public.desktop_ai_personal_submit(uuid,uuid,text,uuid,uuid,text,text),public.desktop_ai_personal_decide(uuid,uuid,text,uuid,boolean) from public,anon,authenticated;
grant execute on function public.desktop_ai_school_terms(uuid,boolean,boolean),public.desktop_ai_set_personal_sharing(uuid,text,boolean),
  public.desktop_ai_personal_submit(uuid,uuid,text,uuid,uuid,text,text),public.desktop_ai_personal_decide(uuid,uuid,text,uuid,boolean) to service_role;

-- Aggregate inside PostgreSQL so the public Web index is independent of PostgREST's row limit.
create or replace function public.desktop_ai_web_qa_index() returns jsonb
language sql stable set search_path=pg_catalog,pg_temp as $$
  select coalesce(jsonb_agg(to_jsonb(p)), '[]'::jsonb) from (
    select serial, max(published_at) as created_at from public.desktop_ai_qa
    where status='published' and web_share_revision is not null group by serial
  ) p
$$;

revoke execute on function public.desktop_ai_set_provider(uuid,text),public.desktop_ai_set_mode(uuid,text),public.desktop_ai_set_provider_mode(uuid,text,text),
  public.desktop_ai_consent(uuid,text,boolean),public.desktop_ai_candidate_result(public.desktop_ai_qa),
  public.desktop_ai_begin_candidate(uuid,uuid,text,text,uuid),public.desktop_ai_begin_candidate(uuid,uuid,text,text,uuid,boolean),
  public.desktop_ai_finish_candidate(uuid,uuid,uuid,uuid,text,text),
  public.desktop_ai_set_provider_mode(uuid,text,text,boolean),public.desktop_ai_begin_candidate(uuid,uuid,text,text,uuid,boolean,uuid),
  public.desktop_ai_decide(uuid,uuid,text,boolean,uuid),public.desktop_ai_web_qa_index(),
  public.desktop_ai_decide(uuid,uuid,text,boolean),public.desktop_ai_question_key(text) from public,anon,authenticated;
grant execute on function public.desktop_ai_set_provider(uuid,text),public.desktop_ai_set_mode(uuid,text),public.desktop_ai_set_provider_mode(uuid,text,text),
  public.desktop_ai_consent(uuid,text,boolean),public.desktop_ai_candidate_result(public.desktop_ai_qa),
  public.desktop_ai_begin_candidate(uuid,uuid,text,text,uuid),public.desktop_ai_begin_candidate(uuid,uuid,text,text,uuid,boolean),
  public.desktop_ai_finish_candidate(uuid,uuid,uuid,uuid,text,text),
  public.desktop_ai_set_provider_mode(uuid,text,text,boolean),public.desktop_ai_begin_candidate(uuid,uuid,text,text,uuid,boolean,uuid),
  public.desktop_ai_decide(uuid,uuid,text,boolean,uuid),public.desktop_ai_web_qa_index(),
  public.desktop_ai_decide(uuid,uuid,text,boolean),public.desktop_ai_question_key(text) to service_role;
notify pgrst,'reload schema';
commit;
