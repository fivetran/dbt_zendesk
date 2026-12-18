{{ config(enabled=var('ctxt__using_zendesk', true) and var('ctxt__zendesk_run_all_models', true) and var('using_ticket_custom_field', True)) }}

{{
    fivetran_utils.union_connections(
        connection_dictionary='zendesk_sources',
        single_source_name='zendesk',
        single_table_name='ticket_custom_field'
    )
}}
