-- Install after desktop_ai.sql. UTC dates are inclusive, matching the project budget period.
begin;

create or replace function public.desktop_ai_usage_report(p_from date, p_to date)
returns jsonb
language sql stable security invoker
set search_path = pg_catalog, public
as $$
  with usage as (
    select user_id, model, kind, status, input_tokens, cached_tokens, output_tokens, estimated_usd
      from public.desktop_ai_usage
     where created_at >= (p_from::timestamp at time zone 'UTC')
       and created_at < ((p_to + 1)::timestamp at time zone 'UTC')
  ), per_model as (
    select model,
           count(*) filter (where kind = 'chat' and status = 'complete') as questions,
           count(*) filter (where kind = 'candidate' and status = 'complete') as extractions,
           coalesce(sum(input_tokens), 0) as input_tokens,
           coalesce(sum(cached_tokens), 0) as cached_input_tokens,
           coalesce(sum(output_tokens), 0) as output_tokens,
           coalesce(sum(estimated_usd), 0) as estimated_usd
      from usage group by model
  )
  select jsonb_build_object(
    'users', (select count(distinct user_id) from usage where status = 'complete'),
    'questions', (select count(*) from usage where kind = 'chat' and status = 'complete'),
    'estimated_usd', (select coalesce(sum(estimated_usd), 0) from per_model),
    'models', (select coalesce(jsonb_agg(to_jsonb(m) order by model), '[]'::jsonb) from per_model m)
  )
$$;

revoke all on function public.desktop_ai_usage_report(date,date) from public, anon, authenticated;
grant execute on function public.desktop_ai_usage_report(date,date) to service_role;

commit;
