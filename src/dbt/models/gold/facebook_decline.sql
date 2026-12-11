WITH annual AS (
    SELECT *
    FROM {{ ref('yearly_share') }}
    WHERE year IN (2015, 2025)
),

coverage AS (
    SELECT
        country,
        year,
        MAX(n_months) AS n_months,
        COALESCE(
            MAX(yearly_share) FILTER (
                WHERE platform = 'Facebook'
            ), 0
        ) AS fb_share
    FROM annual
    GROUP BY country, year
),

ranked_platforms AS (
    SELECT
        country,
        year,
        platform,
        ROW_NUMBER() OVER (
            PARTITION BY country, year
            ORDER BY yearly_share DESC, platform ASC
        ) AS platform_rank
    FROM annual
    WHERE platform <> 'Other'
),

annual_results AS (
    SELECT
        c.country,
        c.year,
        c.n_months,
        c.fb_share,
        p.platform AS top_platform
    FROM coverage c
    LEFT JOIN ranked_platforms p
        ON c.country = p.country
        AND c.year = p.year
        AND p.platform_rank = 1
),

comparison AS (
    SELECT
        a.country,
        a.fb_share AS fb_2015,
        b.fb_share AS fb_2025,
        b.fb_share - a.fb_share AS delta_raw,
        a.top_platform AS top_platform_2015,
        b.top_platform AS top_platform_2025,
        a.n_months AS n_months_2015,
        b.n_months AS n_months_2025
    FROM annual_results a
    JOIN annual_results b USING (country)
    WHERE a.year = 2015 AND b.year = 2025
)

SELECT
    country,
    ROUND(fb_2015, 2) AS fb_share_2015,
    ROUND(fb_2025, 2) AS fb_share_2025,
    ROUND(delta_raw, 2) AS delta_pts,
    top_platform_2015,
    top_platform_2025,
    (
        top_platform_2015 = 'Facebook'
        AND top_platform_2025 <> 'Facebook'
    ) AS lost_first_place,
    CAST(ROW_NUMBER() OVER (
        ORDER BY delta_raw ASC, country ASC
    ) AS INTEGER) AS rank_by_decline,
    CAST(n_months_2015 AS INTEGER) AS n_months_2015,
    CAST(n_months_2025 AS INTEGER) AS n_months_2025,
    (
        n_months_2015 < 6
        OR n_months_2025 < 6
    ) AS low_coverage
FROM comparison
