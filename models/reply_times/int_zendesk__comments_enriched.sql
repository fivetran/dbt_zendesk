{{ config(enabled=var('ctxt__using_zendesk', true) and var('ctxt__zendesk_run_all_models', true)) }}

{% set using_user_role_histories = var('using_user_role_histories', True) and var('using_audit_log', False) %}

with ticket_comment as (

    select *
    from {{ ref('int_zendesk__updates') }}
    where field_name = 'comment'

), users as (

    select *
    from {{ ref('int_zendesk__user_role_history' if using_user_role_histories else 'int_zendesk__user_aggregates') }}

), joined as (

    select 

        ticket_comment.*,
        -- check is_internal_role first so internal_user_criteria can reclassify 'not set' and 'end-user' roles
        case when commenter.is_internal_role then 'internal_comment'
            when commenter.role in ('not set', 'end-user') then 'external_comment'
            else 'unknown'
            end as commenter_role
    
    from ticket_comment
    join users as commenter
        on commenter.user_id = ticket_comment.user_id
        and commenter.source_relation = ticket_comment.source_relation

    {% if using_user_role_histories %}
        and ticket_comment.valid_starting_at >= commenter.valid_starting_at
        and ticket_comment.valid_starting_at < commenter.valid_ending_at 
    {% endif %}

), add_previous_commenter_role as (
    /*
    In int_zendesk__ticket_reply_times we will only be focusing on reply times between public tickets.
    The below union explicitly identifies the previous commenter roles of public and not public comments.
    */
    select
        *,
        coalesce(
            lag(commenter_role) over (partition by ticket_id {{ fivetran_utils.partition_by_source_relation(package_name='zendesk') }} order by valid_starting_at, commenter_role)
            , 'first_comment') 
            as previous_commenter_role
    from joined
    where is_public

    union all

    select
        *,
        'non_public_comment' as previous_commenter_role
    from joined
    where not is_public
)

select 
    *,
    first_value(valid_starting_at) over (partition by ticket_id {{ fivetran_utils.partition_by_source_relation(package_name='zendesk') }} order by valid_starting_at desc, ticket_id rows unbounded preceding) as last_comment_added_at,
    -- Only internal comments created strictly before a public comment count as preceding it. Sorting public comments first within a
    -- shared created timestamp keeps a same-second internal comment from counting. Without this, the count depends on warehouse
    -- row order and can change between runs.
    sum(case when not is_public then 1 else 0 end) over (partition by ticket_id {{ fivetran_utils.partition_by_source_relation(package_name='zendesk') }} order by valid_starting_at, is_public desc rows between unbounded preceding and current row) as previous_internal_comment_count
from add_previous_commenter_role