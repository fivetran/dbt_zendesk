{{ config(enabled=var('ctxt__using_zendesk', true) and var('ctxt__zendesk_run_all_models', true)) }}

with reply_time_calendar_hours_sla as (
  
  select *
  from {{ ref('int_zendesk__reply_time_calendar_hours') }}

{% if var('using_schedules', True) %}
), reply_time_business_hours_sla as (

  select *
  from {{ ref('int_zendesk__reply_time_business_hours') }}
{% endif %}

), ticket_updates as (
  select *
  from {{ ref('int_zendesk__updates') }}

), reply_time as (

  select *
  from {{ ref('int_zendesk__commenter_reply_at') }}

), reply_time_breached_at as (

  select
    source_relation,
    ticket_id,
    sla_policy_name,
    metric,
    cast(ticket_created_at as {{ dbt.type_timestamp() }}) as ticket_created_at,
    cast(sla_applied_at as {{ dbt.type_timestamp() }}) as sla_applied_at,
    cast(sla_applied_at as {{ dbt.type_timestamp() }}) as sla_schedule_start_at,
    cast(null as {{ dbt.type_timestamp() }}) as sla_schedule_end_at,
    cast(null as {{ dbt.type_numeric() }}) as sum_lapsed_business_minutes,
    target,
    in_business_hours,
    priority_applied,
    cast(sla_breach_at as {{ dbt.type_timestamp() }}) as sla_breach_at,
    cast(null as {{ dbt.type_numeric() }}) as week_number,
    cast(null as {{ dbt.type_numeric() }}) as total_schedule_weekly_business_minutes
  from reply_time_calendar_hours_sla

{% if var('using_schedules', True) %}

  union all

  select
    source_relation,
    ticket_id,
    sla_policy_name,
    metric,
    cast(ticket_created_at as {{ dbt.type_timestamp() }}) as ticket_created_at,
    cast(sla_applied_at as {{ dbt.type_timestamp() }}) as sla_applied_at,
    cast(sla_schedule_start_at as {{ dbt.type_timestamp() }}) as sla_schedule_start_at,
    cast(sla_schedule_end_at as {{ dbt.type_timestamp() }}) as sla_schedule_end_at,
    sum_lapsed_business_minutes,
    target,
    in_business_hours,
    priority_applied,
    cast(sla_breach_exact_time as {{ dbt.type_timestamp() }}) as sla_breach_at,
    week_number,
    total_schedule_weekly_business_minutes
  from reply_time_business_hours_sla
{% endif %}

-- Now that we have the breach time, see when the first reply after the sla policy was applied took place.
), ticket_status_changes as (
  select
    source_relation,
    ticket_id,
    valid_starting_at,
    value,
    -- the next time the ticket was reopened, so solves that were reopened can be identified (deleted is not a reopen)
    min(case when value not in ('solved','closed','deleted') then valid_starting_at end) over (
      partition by ticket_id {{ fivetran_utils.partition_by_source_relation(package_name='zendesk') }}
      -- a solve sorts before any status change at the same timestamp, so a same-instant reopen is still caught
      order by valid_starting_at, case when value in ('solved','closed') then 0 else 1 end
      rows between current row and unbounded following) as reopened_at
  from ticket_updates
  where field_name = 'status'

), ticket_solved_times as (
  select
    source_relation,
    ticket_id,
    valid_starting_at as solved_at,
    reopened_at
  from ticket_status_changes
  where value in ('solved','closed')

), reply_time_breached_at_with_reply_timestamp as (

  select
    reply_time_breached_at.source_relation,
    reply_time_breached_at.ticket_id,
    reply_time_breached_at.sla_policy_name,
    reply_time_breached_at.metric,
    reply_time_breached_at.ticket_created_at,
    reply_time_breached_at.sla_applied_at,
    reply_time_breached_at.sum_lapsed_business_minutes,
    reply_time_breached_at.target,
    reply_time_breached_at.in_business_hours,
    reply_time_breached_at.priority_applied,
    reply_time_breached_at.sla_breach_at,
    reply_time_breached_at.week_number,
    min(reply_time_breached_at.sla_schedule_start_at) as sla_schedule_start_at,
    min(reply_time_breached_at.sla_schedule_end_at) as sla_schedule_end_at,
    min(reply_at) as agent_reply_at
  from reply_time_breached_at
  left join reply_time
    on reply_time.ticket_id = reply_time_breached_at.ticket_id
    and reply_time.reply_at > reply_time_breached_at.sla_applied_at
    and reply_time.source_relation = reply_time_breached_at.source_relation
  {{ dbt_utils.group_by(n=12) }}

), reply_time_breached_at_with_next_reply_timestamp as (

  select
    reply_time_breached_at_with_reply_timestamp.source_relation,
    reply_time_breached_at_with_reply_timestamp.ticket_id,
    reply_time_breached_at_with_reply_timestamp.sla_policy_name,
    reply_time_breached_at_with_reply_timestamp.metric,
    reply_time_breached_at_with_reply_timestamp.ticket_created_at,
    reply_time_breached_at_with_reply_timestamp.sla_applied_at,
    reply_time_breached_at_with_reply_timestamp.sum_lapsed_business_minutes,
    reply_time_breached_at_with_reply_timestamp.target,
    reply_time_breached_at_with_reply_timestamp.in_business_hours,
    reply_time_breached_at_with_reply_timestamp.priority_applied,
    reply_time_breached_at_with_reply_timestamp.sla_breach_at,
    reply_time_breached_at_with_reply_timestamp.week_number,
    reply_time_breached_at_with_reply_timestamp.sla_schedule_start_at,
    reply_time_breached_at_with_reply_timestamp.sla_schedule_end_at,
    reply_time_breached_at_with_reply_timestamp.agent_reply_at,
    min(ticket_solved_times.solved_at) as next_solved_at
  from reply_time_breached_at_with_reply_timestamp
  left join ticket_solved_times
    on reply_time_breached_at_with_reply_timestamp.ticket_id = ticket_solved_times.ticket_id
    and ticket_solved_times.solved_at > reply_time_breached_at_with_reply_timestamp.sla_applied_at
    and ticket_solved_times.source_relation = reply_time_breached_at_with_reply_timestamp.source_relation
    -- ignore solves that were reopened before the reply, matching int_zendesk__reply_time_business_hours
    and (ticket_solved_times.reopened_at is null or ticket_solved_times.reopened_at > reply_time_breached_at_with_reply_timestamp.agent_reply_at)
  {{ dbt_utils.group_by(n=15) }}

), lagging_time_block as (
  select
    *,
    row_number() over (partition by ticket_id, sla_policy_name, metric, sla_applied_at {{ fivetran_utils.partition_by_source_relation(package_name='zendesk') }} order by sla_schedule_start_at) as day_index,
    lead(sla_schedule_start_at) over (partition by ticket_id, sla_policy_name, metric, sla_applied_at {{ fivetran_utils.partition_by_source_relation(package_name='zendesk') }} order by sla_schedule_start_at) as next_schedule_start,
    min(sla_breach_at) over (partition by ticket_id, sla_policy_name, metric, sla_applied_at {{ fivetran_utils.partition_by_source_relation(package_name='zendesk') }} order by sla_schedule_start_at rows unbounded preceding) as first_sla_breach_at,
    coalesce(lag(sum_lapsed_business_minutes) over (partition by ticket_id, sla_policy_name, metric, sla_applied_at {{ fivetran_utils.partition_by_source_relation(package_name='zendesk') }} order by sla_schedule_start_at), 0) as sum_lapsed_business_minutes_new,
    {{ dbt.datediff("sla_schedule_start_at", "agent_reply_at", 'second') }} / 60 as total_runtime_minutes -- total minutes from sla_schedule_start_at and agent reply time, before taking into account SLA end time
  from reply_time_breached_at_with_next_reply_timestamp

), filtered_reply_times as (
  select
    *
  from lagging_time_block
  where (
    in_business_hours
      and ((
        agent_reply_at >= sla_schedule_start_at and agent_reply_at <= sla_schedule_end_at) -- ticket is replied to between a schedule window
        or (agent_reply_at < sla_schedule_start_at and sum_lapsed_business_minutes_new = 0 and sla_breach_at = first_sla_breach_at and day_index = 1) -- ticket is replied to before any schedule begins and no business minutes have been spent on it
        or (agent_reply_at is null and next_solved_at >= sla_schedule_start_at and next_solved_at < next_schedule_start) -- There are no reply times, but the ticket is closed and we should capture the closed date as the first and/or next reply time if there is not one preceding.
        or (next_solved_at is null and agent_reply_at is null and {{ dbt.current_timestamp() }} >= sla_schedule_start_at and ({{ dbt.current_timestamp() }} < next_schedule_start or next_schedule_start is null)) -- ticket is not replied to and therefore active. But only bring through the active SLA record that is most recent (after the last SLA schedule starts but before the next, or if there does not exist a next SLA schedule start time)  
        or (agent_reply_at > sla_schedule_end_at and (agent_reply_at < next_schedule_start or next_schedule_start is null)) -- ticket is replied to outside sla schedule hours
      ) and sla_schedule_start_at <= {{ dbt.current_timestamp() }}) -- To help limit the data we do not want to bring through any schedule rows in the future.
    or not in_business_hours

), filtered_reply_times_ranked as (
  -- When a ticket transitions between schedules, the upstream fan-out in
  -- int_zendesk__reply_time_business_hours can produce multiple rows per SLA period
  -- (one per schedule). Deduplicate here before the lead()/lag() window functions
  -- so stale-SLA detection and elapsed-time calculations operate on a clean stream.
  select
    *,
    row_number() over (
      partition by ticket_id, sla_policy_name, metric, sla_applied_at, in_business_hours {{ fivetran_utils.partition_by_source_relation(package_name='zendesk') }}
      order by
        -- prefer the row where the reply falls inside the schedule window
        case when agent_reply_at is not null
             and agent_reply_at >= sla_schedule_start_at
             and agent_reply_at <= sla_schedule_end_at
             then 0 else 1 end asc,
        -- prefer the row where the ticket was solved inside the schedule window
        case when agent_reply_at is null
             and next_solved_at is not null
             and next_solved_at >= sla_schedule_start_at
             and (next_solved_at < next_schedule_start or next_schedule_start is null)
             then 0 else 1 end asc,
        sla_schedule_start_at desc
    ) as dedup_rn
  from filtered_reply_times

), reply_time_breached_at_remove_old_sla as (
  select
    *,
    {{ dbt.current_timestamp() }} as current_time_check,
    lead(sla_applied_at) over (partition by ticket_id, metric, in_business_hours {{ fivetran_utils.partition_by_source_relation(package_name='zendesk') }} order by sla_applied_at) as updated_sla_policy_starts_at,
    case when
      lead(sla_applied_at) over (partition by ticket_id, metric, in_business_hours {{ fivetran_utils.partition_by_source_relation(package_name='zendesk') }} order by sla_applied_at) --updated sla policy start at time
      < sla_breach_at then true else false end as is_stale_sla_policy,
    case when (sla_breach_at < agent_reply_at and sla_breach_at < next_solved_at)
                or (sla_breach_at < agent_reply_at and next_solved_at is null)
                or (agent_reply_at is null and sla_breach_at < next_solved_at)
                or (agent_reply_at is null and next_solved_at is null)
      then true
      else false
        end as is_sla_breached,
    sum_lapsed_business_minutes_new + total_runtime_minutes as total_new_minutes
  from filtered_reply_times_ranked
  where dedup_rn = 1

), reply_time_breach as ( 
  select  
    *,
    case when is_sla_breached
      then sla_breach_at -- If the SLA was breached then record that time as the breach 
      else coalesce(agent_reply_at, next_solved_at) -- If the SLA was not breached then record either the agent_reply_at or next_solve_at as the breach event time as it was achieved.
    end as sla_update_at,
    case when total_runtime_minutes < 0 -- agent has already replied to prior to this SLA schedule
        then 0 -- so don't add new minutes to the SLA
      when total_new_minutes > sum_lapsed_business_minutes -- if total runtime, regardless of when the SLA schedule ended, is more than the total lapsed business minutes, that means the agent replied after the SLA schedule
          then sum_lapsed_business_minutes -- the elapsed time after the SLA end time should not be calculated as part of the business minutes, therefore sla_elapsed_time should only be sum_lapsed_business_minutes
      else sum_lapsed_business_minutes_new + ({{ dbt.datediff("sla_schedule_start_at", "coalesce(agent_reply_at, next_solved_at, current_time_check)", 'second') }} / 60) -- otherwise, the sla_elapsed_time will be sum_lapsed_business_minutes_new (the prior record's sum_lapsed_business_minutes) plus the minutes between SLA schedule start and agent_reply_time. If the agent hasn't replied yet, then the minute counter is still running, hence the coalesce of agent_reply_time and current_time_check.
    end as sla_elapsed_time
  from reply_time_breached_at_remove_old_sla 
)

select *
from reply_time_breach