{{ config(enabled=var('ctxt__using_zendesk', true)) }}


with base as (

    select * 
    from {{ ref('stg_zendesk__ticket_tmp') }}

),

fields as (

    select
        /*
        The below macro is used to generate the correct SQL for package staging models. It takes a list of columns 
        that are expected/needed (staging_columns from dbt_zendesk/models/tmp/) and compares it with columns 
        in the source (source_columns from dbt_zendesk/macros/).
        For more information refer to our dbt_fivetran_utils documentation (https://github.com/fivetran/dbt_fivetran_utils.git).
        */
        {{
            fivetran_utils.fill_staging_columns(
                source_columns=adapter.get_columns_in_relation(ref('stg_zendesk__ticket_tmp')),
                staging_columns=get_ticket_columns()
            )
        }}

        {{ fivetran_utils.apply_source_relation(package_name='zendesk') }}
        
    from base
),

final as (
    
    select 
        id as ticket_id,
        _fivetran_synced,
        _fivetran_deleted,
        assignee_id,
        brand_id,
        cast(created_at as {{ dbt.type_timestamp() }}) as created_at,
        cast(updated_at as {{ dbt.type_timestamp() }}) as updated_at,
        description,
        due_at,
        group_id,
        external_id,
        is_public,
        organization_id,
        priority,
        recipient,
        requester_id,
        status,
        subject,
        problem_id,
        submitter_id,
        ticket_form_id,
        type,
        url,
        via_channel as created_channel,
        via_source_from_id as source_from_id,
        via_source_from_title as source_from_title,
        via_source_rel as source_rel,
        via_source_to_address as source_to_address,
        via_source_to_name as source_to_name,
        source_relation

        {{ fivetran_utils.fill_pass_through_columns('zendesk__ticket_passthrough_columns') }}

    from fields
)

select * 
from final
