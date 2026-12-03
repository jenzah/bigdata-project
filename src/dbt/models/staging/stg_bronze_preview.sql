SELECT *
FROM read_csv_auto(
    '../data/raw/*-2015-01.csv',
    header = true,
    all_varchar = true
)
