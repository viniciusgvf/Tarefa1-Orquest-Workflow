CREATE TABLE IF NOT EXISTS category_metrics (
    execution_date DATE,
    category TEXT,
    avg_price NUMERIC,
    min_price NUMERIC,
    max_price NUMERIC,
    total_products INTEGER,

    PRIMARY KEY (
        execution_date,
        category
    )
);