{{ config(enabled=var('ctxt__using_zendesk', true)) }}

{{
    fivetran_utils.union_connections(
        connection_dictionary='zendesk_sources', 
        single_source_name='zendesk', 
        single_table_name='ticket_comment'
    )
}}