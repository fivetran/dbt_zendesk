--To disable this model, set the using_ticket_form_history variable within your dbt_project.yml file to False.
{{ config(enabled=var('ctxt__using_zendesk', true) and var('using_ticket_form_history', True)) }}

{{
    fivetran_utils.union_connections(
        connection_dictionary='zendesk_sources', 
        single_source_name='zendesk', 
        single_table_name='ticket_form_history'
    )
}}