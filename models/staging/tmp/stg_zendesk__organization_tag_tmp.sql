--To disable this model, set the using_organization_tags variable within your dbt_project.yml file to False.
{{ config(enabled=var('ctxt__using_zendesk', true) and var('ctxt__zendesk_run_all_models', true) and var('using_organization_tags', True) and var('using_organizations', True)) }}

{{
    fivetran_utils.union_connections(
        connection_dictionary='zendesk_sources', 
        single_source_name='zendesk', 
        single_table_name='organization_tag'
    )
}}