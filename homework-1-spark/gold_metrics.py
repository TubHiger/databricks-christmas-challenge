def signals_sql(relation):
    return f"""
    WITH averages AS (
      SELECT source, symbol, bar_interval, bar_date, close,
        CASE WHEN COUNT(close) OVER w50 = 50
             THEN AVG(close) OVER w50 END AS sma_50,
        CASE WHEN COUNT(close) OVER w200 = 200
             THEN AVG(close) OVER w200 END AS sma_200
      FROM {relation}
      WINDOW
        w50 AS (PARTITION BY source, symbol, bar_interval ORDER BY bar_date
                ROWS BETWEEN 49 PRECEDING AND CURRENT ROW),
        w200 AS (PARTITION BY source, symbol, bar_interval ORDER BY bar_date
                 ROWS BETWEEN 199 PRECEDING AND CURRENT ROW)
    ),
    compared AS (
      SELECT *,
        LAG(sma_50)  OVER (PARTITION BY source, symbol, bar_interval ORDER BY bar_date) AS prev_sma_50,
        LAG(sma_200) OVER (PARTITION BY source, symbol, bar_interval ORDER BY bar_date) AS prev_sma_200
      FROM averages
    )
    SELECT *,
      CASE
        WHEN prev_sma_50 <= prev_sma_200 AND sma_50 > sma_200 THEN 'golden_cross'
        WHEN prev_sma_50 >= prev_sma_200 AND sma_50 < sma_200 THEN 'death_cross'
      END AS signal_type
    FROM compared
    """