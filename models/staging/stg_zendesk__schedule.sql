--To disable this model, set the using_schedules variable within your dbt_project.yml file to False.
{{ config(enabled=var('ctxt__using_zendesk', true) and var('ctxt__zendesk_run_all_models', true) and var('using_schedules', True)) }}

with base as (

    select * 
    from {{ ref('stg_zendesk__schedule_tmp') }}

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
                source_columns=adapter.get_columns_in_relation(ref('stg_zendesk__schedule_tmp')),
                staging_columns=get_schedule_columns()
            )
        }}
        
        {{ fivetran_utils.apply_source_relation(package_name='zendesk') }}

    from base
),

final as (
    
    select 
        cast(id as {{ dbt.type_string() }}) as schedule_id, --need to convert from numeric to string for downstream models to work properly
        end_time,
        start_time,
        name as schedule_name,
        created_at,
        time_zone,
        source_relation
        
    from fields
    where not coalesce(_fivetran_deleted, false)
)

select * 
from final
