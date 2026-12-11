WITH files AS (
    SELECT
        regexp_extract(filename, '[^/]+$', 0) AS source_file,
        content
    FROM read_text('bronze_cache/*.csv')
),

lines AS (
    SELECT
        source_file,
        unnest(string_split(content, chr(10))) AS line
    FROM files
),

fields AS (
    SELECT
        source_file,
        list_transform(
            string_split(replace(line, chr(65279), ''), ','),
            lambda x: trim(trim(trim(x), '"'))
        ) AS cells
    FROM lines
    WHERE trim(line) <> ''
),

headers AS (
    SELECT source_file, cells[2:] AS countries
    FROM fields
    WHERE cells[1] = 'Social Media'
),

platforms AS (
    SELECT
        source_file,
        cells[1] AS raw_platform,
        cells[2:] AS raw_values
    FROM fields
    WHERE cells[1] <> 'Social Media'
),

expanded AS (
    SELECT
        p.source_file,
        p.raw_platform,
        unnest(h.countries) AS raw_country,
        unnest(p.raw_values) AS raw_value
    FROM platforms p
    JOIN headers h USING (source_file)
)

SELECT
    source_file,
    raw_country,
    raw_platform,
    raw_value,
    TRY_CAST(
        regexp_extract(source_file, '([0-9]{4})-([0-9]{2})\.csv$', 1)
        AS INTEGER
    ) AS year,
    TRY_CAST(
        regexp_extract(source_file, '([0-9]{4})-([0-9]{2})\.csv$', 2)
        AS INTEGER
    ) AS month,
    TRY_CAST(
        replace(raw_value, '%', '') AS DOUBLE
    ) AS share_pct
FROM expanded
