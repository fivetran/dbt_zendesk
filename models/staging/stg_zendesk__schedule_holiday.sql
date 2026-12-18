--To disable this model, set the using_schedules or using_holidays variable within your dbt_project.yml file to False.
{{ config(enabled=var('ctxt__using_zendesk', true) and var('ctxt__zendesk_run_all_models', true) and var('using_schedules', True) and var('using_holidays', True)) }}

with base as (

    select * 
    from {{ ref('stg_zendesk__schedule_holiday_tmp') }}
),

fields as (

    select
        {{
            fivetran_utils.fill_staging_columns(
                source_columns=adapter.get_columns_in_relation(ref('stg_zendesk__schedule_holiday_tmp')),
                staging_columns=get_schedule_holiday_columns()
            )
        }}

        {{ fivetran_utils.apply_source_relation(package_name='zendesk') }}

    from base
),

final as (
    
    select
        _fivetran_deleted,
        cast(_fivetran_synced as {{ dbt.type_timestamp() }} ) as _fivetran_synced,
        cast(end_date as {{ dbt.type_timestamp() }} ) as holiday_end_date_at,
        cast(id as {{ dbt.type_string() }} ) as holiday_id,
        name as holiday_name,
        cast(schedule_id as {{ dbt.type_string() }} ) as schedule_id,
        cast(start_date as {{ dbt.type_timestamp() }} ) as holiday_start_date_at,
        source_relation
        
    from fields
)

select *
from final
