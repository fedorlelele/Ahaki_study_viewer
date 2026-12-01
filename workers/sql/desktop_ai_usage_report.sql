-- Install after desktop_ai.sql. UTC dates are inclusive, matching the project budget period.
begin;

create or replace function public.desktop_ai_usage_report(p_from date, p_to date)
returns jsonb
-- Only the trusted Worker can execute this function. It can obtain an email
-- for billed usage without a general grant to read accounts in auth.users.
language sql stable security definer
set search_path = pg_catalog, pg_temp
as $$
  with usage as (
    select model, user_id,
           count(distinct user_id) filter (where status = 'complete') as users,
           count(*) filter (where kind = 'chat' and status = 'complete') as questions,
           count(*) filter (where kind = 'candidate' and status = 'complete') as extractions,
           coalesce(sum(input_tokens), 0) as input_tokens,
           coalesce(sum(cached_tokens), 0) as cached_input_tokens,
           coalesce(sum(output_tokens), 0) as output_tokens,
           coalesce(sum(estimated_usd), 0) as estimated_usd,
           max(created_at) as last_used_at
      from public.desktop_ai_usage
     where created_at >= (p_from::timestamp at time zone 'UTC')
       and created_at < ((p_to + 1)::timestamp at time zone 'UTC')
     group by grouping sets ((), (model), (user_id))
  ), per_model as (
    select model, questions, extractions, input_tokens, cached_input_tokens, output_tokens, estimated_usd
      from usage where model is not null
  ), per_user as (
    select u.user_id, a.email, u.questions, u.extractions, u.input_tokens,
           u.cached_input_tokens, u.output_tokens, u.estimated_usd, u.last_used_at
      from usage u join auth.users a on a.id = u.user_id
  )
  select jsonb_build_object(
    'users', totals.users,
    'questions', totals.questions,
    'estimated_usd', totals.estimated_usd,
    'models', (select coalesce(jsonb_agg(to_jsonb(m) order by m.model), '[]'::jsonb) from per_model m),
    'per_user', (select coalesce(jsonb_agg(to_jsonb(u) order by u.questions desc, u.email, u.user_id), '[]'::jsonb) from per_user u)
  )
  from usage totals where totals.user_id is null and totals.model is null
$$;

revoke all on function public.desktop_ai_usage_report(date,date) from public, anon, authenticated;
grant execute on function public.desktop_ai_usage_report(date,date) to service_role;

commit;
