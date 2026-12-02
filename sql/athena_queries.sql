-- ===== Q1. Validacion general: filas, defaults y tasa de default global =====
SELECT COUNT(*) AS total_prestamos,
       SUM(loan_status) AS total_default,
       ROUND(100.0 * AVG(CAST(loan_status AS DOUBLE)), 2) AS tasa_default_pct
FROM creditrisk_db.credit_risk_curated;

-- ===== Q2. Datos faltantes marcados en el ETL =====
SELECT SUM(int_rate_missing) AS sin_tasa_interes,
       SUM(emp_length_missing) AS sin_antiguedad_laboral
FROM creditrisk_db.credit_risk_curated;

-- ===== Q3. Default y tasa de interes por calificacion (loan_grade) =====
SELECT loan_grade,
       COUNT(*) AS prestamos,
       ROUND(100.0 * AVG(CAST(loan_status AS DOUBLE)), 1) AS tasa_default_pct,
       ROUND(AVG(loan_int_rate), 2) AS tasa_interes_prom
FROM creditrisk_db.credit_risk_curated
GROUP BY loan_grade
ORDER BY loan_grade;

-- ===== Q4. Default por tipo de vivienda =====
SELECT person_home_ownership,
       COUNT(*) AS prestamos,
       ROUND(100.0 * AVG(CAST(loan_status AS DOUBLE)), 1) AS tasa_default_pct
FROM creditrisk_db.credit_risk_curated
GROUP BY person_home_ownership
ORDER BY tasa_default_pct DESC;

-- ===== Q5. Default por proporcion prestamo/ingreso (con LAG) =====
WITH por_rango AS (
    SELECT lti_bracket,
           COUNT(*) AS prestamos,
           100.0 * AVG(CAST(loan_status AS DOUBLE)) AS tasa_default_pct
    FROM creditrisk_db.credit_risk_curated
    GROUP BY lti_bracket
)
SELECT lti_bracket,
       prestamos,
       ROUND(tasa_default_pct, 1) AS tasa_default_pct,
       ROUND(tasa_default_pct - LAG(tasa_default_pct) OVER (ORDER BY lti_bracket), 1) AS salto_vs_rango_anterior
FROM por_rango
ORDER BY lti_bracket;

-- ===== Q6. Default por segmento de riesgo =====
SELECT risk_segment,
       COUNT(*) AS prestamos,
       ROUND(100.0 * AVG(CAST(loan_status AS DOUBLE)), 1) AS tasa_default_pct
FROM creditrisk_db.credit_risk_curated
GROUP BY risk_segment
ORDER BY tasa_default_pct;

-- ===== Q7. Historial previo de incumplimiento =====
SELECT cb_person_default_on_file,
       COUNT(*) AS prestamos,
       ROUND(100.0 * AVG(CAST(loan_status AS DOUBLE)), 1) AS tasa_default_pct
FROM creditrisk_db.credit_risk_curated
GROUP BY cb_person_default_on_file
ORDER BY cb_person_default_on_file;

-- ===== Q8. Ranking de motivos de prestamo (CTE + RANK + % del total) =====
WITH por_motivo AS (
    SELECT loan_intent,
           COUNT(*) AS prestamos,
           SUM(loan_status) AS defaults,
           AVG(CAST(loan_status AS DOUBLE)) AS tasa
    FROM creditrisk_db.credit_risk_curated
    GROUP BY loan_intent
)
SELECT loan_intent,
       prestamos,
       defaults,
       ROUND(100.0 * tasa, 1) AS tasa_default_pct,
       RANK() OVER (ORDER BY tasa DESC) AS ranking_riesgo,
       ROUND(100.0 * defaults / SUM(defaults) OVER (), 1) AS pct_del_total_de_defaults
FROM por_motivo
ORDER BY ranking_riesgo;
