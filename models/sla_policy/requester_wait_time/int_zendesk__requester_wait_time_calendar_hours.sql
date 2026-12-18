{{ config(enabled=var('ctxt__using_zendesk', true) and var('ctxt__zendesk_run_all_models', true)) }}

-- Calculate breach time for requester wait time, calendar hours
with requester_wait_time_filtered_statuses as (

  select *
  from {{ ref('int_zendesk__requester_wait_time_filtered_statuses') }}
  where not in_business_hours

), requester_wait_time_calendar_minutes as (

  select 
    *,
    {{ dbt.datediff(
        'valid_starting_at',
        'valid_ending_at',
        'minute' )}} as calendar_minutes,
    sum({{ dbt.datediff(
            'valid_starting_at', 
            'valid_ending_at', 
            'minute') }} ) 
      over (partition by ticket_id, sla_applied_at {{ fivetran_utils.partition_by_source_relation(package_name='zendesk') }} order by valid_starting_at rows between unbounded preceding and current row) as running_total_calendar_minutes
  from requester_wait_time_filtered_statuses

), requester_wait_time_calendar_minutes_flagged as (

select 
  requester_wait_time_calendar_minutes.*,
  target - running_total_calendar_minutes as remaining_target_minutes,
  case when (target - running_total_calendar_minutes) < 0 
      and 
        (lag(target - running_total_calendar_minutes) over
        (partition by ticket_id, sla_applied_at {{ fivetran_utils.partition_by_source_relation(package_name='zendesk') }} order by valid_starting_at) >= 0 
        or 
        lag(target - running_total_calendar_minutes) over
        (partition by ticket_id, sla_applied_at {{ fivetran_utils.partition_by_source_relation(package_name='zendesk') }} order by valid_starting_at) is null) 
        then true else false end as is_breached_during_schedule
        
from  requester_wait_time_calendar_minutes

), final as (
  select
    *,
    (remaining_target_minutes + calendar_minutes) as breach_minutes,
    {{ fivetran_utils.timestamp_add(
      "second",
      "cast(((remaining_target_minutes + calendar_minutes) * 60) as " ~ dbt.type_int() ~ " )",
      "valid_starting_at"
      ) }} as sla_breach_at
  from requester_wait_time_calendar_minutes_flagged

)

select *
from final