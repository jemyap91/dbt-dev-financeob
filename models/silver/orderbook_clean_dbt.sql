{{
    config(
        materialized='incremental',
        unique_key='row_hash',
        incremental_strategy='merge',
        file_format='delta'
    )
}}

-- Read directly from bronze layer
with bronze_data as (
    select * from {{ source('bronze', 'orderbook') }}
    {% if is_incremental() %}
    where source_mtime > (select max(source_mtime) from {{ this }})
    {% endif %}
),

-- Remove duplicates based on row_hash (already calculated in bronze)
deduplicated as (
    select *
    from bronze_data
    qualify row_number() over (partition by row_hash order by source_mtime desc) = 1
),

-- Clean string columns and drop local currency columns
cleaned as (
    select
        -- Cleaned string columns
        trim(JobNumber) as JobNumber,
        trim(Office) as Office,
        trim(office_div) as office_div,
        trim(ProjectTitle) as ProjectTitle,
        trim(Client) as Client,
        trim(location_country) as location_country,
        
        -- Keep only USD financial columns (drop GrossFee, GrossFeeEarned, GrossFeeYetToBeEarned)
        gross_fee_usd,
        fee_earned_usd,
        gross_fee_yet_to_be_earned_usd,
        
        trim(Currency) as Currency,
        trim(Status) as Status,
        NewProject,
        StartDate,
        anticipated_end_date,
        trim(ProjectType) as ProjectType,
        
        -- Metadata columns
        source_file,
        source_mtime,
        data_year,
        data_month,
        data_month_num,
        data_collection_date,
        row_hash
        
    from deduplicated
),

-- Add data quality flags
quality_flags as (
    select
        *,
        
        -- Flag valid records (must have core fields)
        case
            when JobNumber is not null
                and ProjectTitle is not null
                and Client is not null
                and Office is not null
            then true
            else false
        end as is_valid_record,
        
        -- Flag financial inconsistencies
        case
            when gross_fee_usd is not null
                and fee_earned_usd is not null
                and gross_fee_yet_to_be_earned_usd is not null
                and abs(gross_fee_usd - (fee_earned_usd + gross_fee_yet_to_be_earned_usd)) > 0.01
            then true
            else false
        end as has_financial_issues,
        
        -- Flag date issues (start date after end date)
        case
            when StartDate is not null
                and anticipated_end_date is not null
                and StartDate > anticipated_end_date
            then true
            else false
        end as has_date_issues
        
    from cleaned
),

-- Standardize ProjectType
project_type_standardized as (
    select
        *,
        upper(regexp_replace(trim(ProjectType), '[\"â€œâ€]', '')) as pt_norm,
        case
            when upper(regexp_replace(trim(ProjectType), '[\"â€œâ€]', '')) = 'COMMERCIAL' then 'Commercial'
            when upper(regexp_replace(trim(ProjectType), '[\"â€œâ€]', '')) = 'RESIDENTIAL' then 'Residential'
            when upper(regexp_replace(trim(ProjectType), '[\"â€œâ€]', '')) = 'MIXED USE DEVELOPMENT' then 'Mixed Use Development'
            when upper(regexp_replace(trim(ProjectType), '[\"â€œâ€]', '')) = 'INDUSTRIAL' then 'Industrial'
            when upper(regexp_replace(trim(ProjectType), '[\"â€œâ€]', '')) = 'INFRASTRUCTURE' then 'Infrastructure'
            when upper(regexp_replace(trim(ProjectType), '[\"â€œâ€]', '')) = 'HOTEL & RESORT' then 'Hotel & Resort'
            when upper(regexp_replace(trim(ProjectType), '[\"â€œâ€]', '')) = 'MINING & RESOURCES' then 'Mining & Resources'
            when upper(regexp_replace(trim(ProjectType), '[\"â€œâ€]', '')) = 'WATER & ENVIRONMENT' then 'Water & Environment'
            when upper(regexp_replace(trim(ProjectType), '[\"â€œâ€]', '')) = 'AVIATION' then 'Aviation'
            when upper(regexp_replace(trim(ProjectType), '[\"â€œâ€]', '')) = 'DATA CENTER' then 'Data Center'
            when upper(regexp_replace(trim(ProjectType), '[\"â€œâ€]', '')) = 'HEALTHCARE' then 'Healthcare'
            when upper(regexp_replace(trim(ProjectType), '[\"â€œâ€]', '')) = 'CANCELLED' then 'Cancelled'
            when upper(regexp_replace(trim(ProjectType), '[\"â€œâ€]', '')) in (
                'COMMUNITY & INSTITUTIONAL',
                'COMMUNITY & INSTITUITIONAL',
                'INSTITUTIONAL'
            ) then 'Community & Institutional'
            when ProjectType is null or trim(ProjectType) = '' then 'Unknown/Null'
            else 'Other/Unknown'
        end as project_type_std
    from quality_flags
),

-- Standardize Status
status_standardized as (
    select
        *,
        regexp_replace(trim(Status), '[\"â€œâ€]', '') as status_raw,
        lower(regexp_replace(regexp_replace(trim(Status), '[\"â€œâ€]', ''), '\\s+', ' ')) as status_norm,
        
        case
            when Status is null or trim(Status) = '' or lower(trim(Status)) in ('null', '0')
                then 'Unknown/Null'
            -- On Hold family
            when lower(regexp_replace(trim(Status), '[\"â€œâ€]', '')) rlike '\\b(interim\\s*on\\s*hold|project\\s*on\\s*hold|on\\s*hold)\\b|^hold\\b'
                then 'On Hold'
            -- Cancelled / Aborted family
            when lower(regexp_replace(trim(Status), '[\"â€œâ€]', '')) rlike '\\b(cancelled|canceled|aborted|ceased)\\b'
                then 'Cancelled/Aborted'
            -- Completed / Closed family
            when lower(regexp_replace(trim(Status), '[\"â€œâ€]', '')) rlike '^(completed|complete|closed|finished)\\b|^completed\\s*\\(vo\\)|^completed-fy\\d{4}'
                then 'Completed/Closed'
            -- On Going family
            when lower(regexp_replace(trim(Status), '[\"â€œâ€]', '')) rlike '^(on\\s*going|project\\s*on\\s*going)\\b'
                then 'On Going'
            -- Active / Open family
            when lower(regexp_replace(trim(Status), '[\"â€œâ€]', '')) rlike '^(active|open)\\b|\\bactive\\b'
                then 'Active/Open'
            else initcap(lower(regexp_replace(regexp_replace(trim(Status), '[\"â€œâ€]', ''), '\\s+', ' ')))
        end as status_std
        
    from project_type_standardized
),

-- Calculate derived fields
derived_fields as (
    select
        *,
        
        -- Project duration in days
        case
            when StartDate is not null and anticipated_end_date is not null
            then datediff(anticipated_end_date, StartDate)
            else null
        end as project_duration_days,
        
        -- Days until project end (from today)
        case
            when anticipated_end_date is not null
            then datediff(anticipated_end_date, current_date())
            else null
        end as days_until_end,
        
        -- Fee completion percentage
        case
            when gross_fee_usd is not null and gross_fee_usd > 0
            then round((fee_earned_usd / gross_fee_usd) * 100, 2)
            else null
        end as fee_completion_pct,
        
        -- Derived project status based on dates and fees
        case
            when datediff(anticipated_end_date, current_date()) < 0 then 'COMPLETED'
            when datediff(anticipated_end_date, current_date()) >= 0 
                and fee_earned_usd > 0 then 'ACTIVE'
            when datediff(anticipated_end_date, current_date()) >= 0 
                and (fee_earned_usd is null or fee_earned_usd = 0) then 'UPCOMING'
            else 'UNKNOWN'
        end as project_status_derived
        
    from status_standardized
)

-- Final select with all columns
select
    -- Original columns
    JobNumber,
    Office,
    office_div,
    ProjectTitle,
    Client,
    location_country,
    gross_fee_usd,
    fee_earned_usd,
    gross_fee_yet_to_be_earned_usd,
    Currency,
    Status,
    NewProject,
    StartDate,
    anticipated_end_date,
    ProjectType,
    
    -- Metadata
    source_file,
    source_mtime,
    data_year,
    data_month,
    data_month_num,
    data_collection_date,
    row_hash,
    
    -- Standardized columns
    project_type_std,
    status_std,
    
    -- Quality flags
    is_valid_record,
    has_financial_issues,
    has_date_issues,
    
    -- Derived fields
    project_duration_days,
    days_until_end,
    fee_completion_pct,
    project_status_derived
    
from derived_fields