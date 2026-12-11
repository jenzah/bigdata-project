WITH standardized AS (
    SELECT
        CASE raw_country
            WHEN 'North Macedonia' THEN 'Macedonia'
            WHEN 'Eswatini' THEN 'Swaziland'
            WHEN 'Czechia' THEN 'Czech Republic'
            WHEN 'Türkiye' THEN 'Turkey'
            WHEN 'Turkiye' THEN 'Turkey'
            WHEN 'Cabo Verde' THEN 'Cape Verde'
            ELSE raw_country
        END AS country,

        year,
        month,
        raw_platform,

        CASE lower(raw_platform)
            WHEN 'twitter' THEN 'X (Twitter)'
            WHEN 'x' THEN 'X (Twitter)'
            WHEN 'twitter/x' THEN 'X (Twitter)'
            WHEN 'x/twitter' THEN 'X (Twitter)'
            WHEN 'x (twitter)' THEN 'X (Twitter)'
            WHEN 'facebook' THEN 'Facebook'
            WHEN 'youtube' THEN 'YouTube'
            WHEN 'instagram' THEN 'Instagram'
            WHEN 'pinterest' THEN 'Pinterest'
            WHEN 'linkedin' THEN 'LinkedIn'
            WHEN 'reddit' THEN 'Reddit'
            WHEN 'tumblr' THEN 'Tumblr'
            WHEN 'stumbleupon' THEN 'StumbleUpon'
            WHEN 'google+' THEN 'Google+'
            WHEN 'vk' THEN 'VKontakte'
            WHEN 'vkontakte' THEN 'VKontakte'
            WHEN 'other' THEN 'Other'
            ELSE raw_platform
        END AS platform,

        share_pct,
        source_file

    FROM {{ ref('stg_statcounter') }}
),

valid AS (
    SELECT *
    FROM standardized
    WHERE year IS NOT NULL
      AND month BETWEEN 1 AND 12
      AND share_pct BETWEEN 0 AND 100
      AND country IS NOT NULL
      AND country <> ''
      AND regexp_replace(country, '__s[0-9]{2}$', '')
          NOT IN (
              'Unknown',
              'Europe',
              'Asia/Pacific Region',
              'Anonymous Proxy',
              'Satellite Provider',
              'European Union',
              'Other',
              '(not set)'
          )
),

deduplicated AS (
    SELECT
        country, year, month, raw_platform,
        platform, share_pct,
        MIN(source_file) AS source_file
    FROM valid
    GROUP BY country, year, month, raw_platform,
             platform, share_pct
),

resolved AS (
    SELECT
        country, year, month, raw_platform, platform,
        AVG(share_pct) AS share_pct,
        MIN(source_file) AS source_file
    FROM deduplicated
    GROUP BY country, year, month, raw_platform, platform
),

merged AS (
    SELECT
        country, year, month, platform,
        ROUND(SUM(share_pct), 4) AS share_pct,
        MIN(source_file) AS source_file
    FROM resolved
    GROUP BY country, year, month, platform
),

traffic AS (
    SELECT
        *,
        SUM(share_pct) OVER (
            PARTITION BY country, year, month
        ) AS total_traffic
    FROM merged
)

SELECT
    country,
    year,
    month,
    platform,
    share_pct,
    source_file
FROM traffic
WHERE total_traffic > 0
