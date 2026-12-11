SELECT
    CAST(COUNT(*) AS INTEGER) AS n_countries,
    CAST(COUNT(*) FILTER (
        WHERE low_coverage
    ) AS INTEGER) AS n_low_coverage,
    CAST(COUNT(*) FILTER (
        WHERE top_platform_2015 = 'Facebook'
    ) AS INTEGER) AS n_fb_first_2015,
    CAST(COUNT(*) FILTER (
        WHERE top_platform_2025 = 'Facebook'
    ) AS INTEGER) AS n_fb_first_2025,
    CAST(COUNT(*) FILTER (
        WHERE lost_first_place
    ) AS INTEGER) AS n_lost_first_place,
    CAST(COUNT(*) FILTER (
        WHERE delta_pts < 0
    ) AS INTEGER) AS n_declined,
    ROUND(AVG(delta_pts), 2) AS avg_delta_pts,
    ROUND(MEDIAN(delta_pts), 2) AS median_delta_pts,
    CAST(COUNT(*) FILTER (
        WHERE NOT low_coverage
    ) AS INTEGER) AS n_countries_reliable,
    AVG(delta_pts) FILTER (
        WHERE NOT low_coverage
    ) AS avg_delta_pts_reliable
FROM {{ ref('facebook_decline') }}
