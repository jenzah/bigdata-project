WITH coverage AS (
    SELECT
        country,
        year,
        COUNT(DISTINCT month) AS n_months
    FROM {{ ref('social_share') }}
    GROUP BY country, year
)

SELECT
    s.country,
    s.year,
    s.platform,
    SUM(s.share_pct) / c.n_months AS yearly_share,
    c.n_months
FROM {{ ref('social_share') }} s
JOIN coverage c USING (country, year)
GROUP BY
    s.country,
    s.year,
    s.platform,
    c.n_months
