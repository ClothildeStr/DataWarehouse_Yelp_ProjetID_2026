
--v2

INSERT INTO FACT_ACTIVITY1 (
    TIME_ID,
    BUSINESS_ID,
    NB_REVIEWS,
    NB_TIPS,
    NB_CHECKINS,
    NB_FACTS,
    STARS_GIVEN,
    INSERT_TS,
    SOURCE_SYSTEM
)
SELECT
    t.time_id,
    tmp.business_id,
    SUM(CASE WHEN tmp.source = 'review' THEN 1 ELSE 0 END) AS nb_reviews,
    SUM(CASE WHEN tmp.source = 'tip' THEN 1 ELSE 0 END) AS nb_tips,
    SUM(CASE WHEN tmp.source = 'checkin' THEN 1 ELSE 0 END) AS nb_checkins,
    COUNT(*) AS nb_facts,                 -- total des événements
    MAX(tmp.STARS_GIVEN) AS stars_given,        -- si plusieurs lignes, on prend la valeur max
    SYSTIMESTAMP AS insert_ts,
    'TMP' AS source_system
FROM TMP tmp
JOIN DIM_TIME t ON tmp.date_event = t.date_value
GROUP BY t.time_id, tmp.business_id;

fact 19915225
      9310250
tmp 30314027