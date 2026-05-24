SELECT *
FROM {{ ref('stg_events') }}
WHERE user_hash NOT IN (
    SELECT user_hash
    FROM {{ source('streampulse', 'gdpr_deletion_requests') }}
)
