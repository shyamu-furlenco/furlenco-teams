# Databricks notebook source
# MAGIC %sql
# MAGIC WITH plan_cancellation AS (
# MAGIC     SELECT
# MAGIC         plc.id                                          AS plan_cancellation_id,
# MAGIC         plc.plan_id,
# MAGIC         plc.state                                       AS plan_cancellation_state,
# MAGIC         -- [MIGRATED] interval '330 minutes' → INTERVAL '330' MINUTES
# MAGIC         plc.created_at + INTERVAL '330' MINUTES         AS plan_cancelled_at,
# MAGIC         plc.user_id,
# MAGIC         pl.name                                         AS plan_name,
# MAGIC         pl.state                                        AS plan_state,
# MAGIC         pl.created_at + INTERVAL '330' MINUTES          AS plan_created_at,
# MAGIC         pl.tenure_start_date, pl.tenure_end_date, pl.charged_till_date,
# MAGIC         pl.tenure_in_months, pl.activation_date,
# MAGIC         pl.renewal_overdue_cycle_start_date, pl.renewal_overdue_cycle_end_date
# MAGIC     FROM
# MAGIC         -- [TABLE] order_management_systems_evolve.Plan_Cancellations → furlenco_silver.*
# MAGIC         furlenco_silver.order_management_systems_evolve.plan_cancellations AS plc
# MAGIC     LEFT JOIN
# MAGIC         furlenco_silver.order_management_systems_evolve.plans AS pl
# MAGIC             ON plc.plan_id = pl.id
# MAGIC     WHERE plc.state <> 'CANCELLED'
# MAGIC ),
# MAGIC
# MAGIC churn_calculation AS (
# MAGIC     SELECT
# MAGIC         pc.*,
# MAGIC         it.id           AS item_id,
# MAGIC         it.name         AS item_name,
# MAGIC         it.state        AS item_state,
# MAGIC         it.pickup_date  AS item_pickup_date
# MAGIC     FROM plan_cancellation AS pc
# MAGIC     LEFT JOIN furlenco_silver.order_management_systems_evolve.items AS it
# MAGIC         ON pc.plan_id = it.plan_id
# MAGIC     WHERE it.state <> 'CANCELLED'
# MAGIC       AND it.pickup_date IS NOT NULL
# MAGIC     QUALIFY ROW_NUMBER() OVER (PARTITION BY pc.plan_id ORDER BY it.pickup_date DESC) = 1
# MAGIC ),
# MAGIC
# MAGIC furbooks_rr_plan AS (
# MAGIC     SELECT
# MAGIC         recognition_type, accountable_entity_id, accountable_entity_type,
# MAGIC         revenue_recognition_schedule_id, start_date, end_date,
# MAGIC         state, vertical, external_reference_type,
# MAGIC         -- [MIGRATED] (end_date - start_date) → DATEDIFF(end_date, start_date)
# MAGIC         ROUND(DATEDIFF(end_date, start_date) / 30.45)   AS tenure_of_last_cycle_fb,
# MAGIC         -- [MIGRATED] json_extract_path_text → get_json_object; ::float → ::DOUBLE
# MAGIC         CASE
# MAGIC             WHEN external_reference_type = 'PLAN_CANCELLATION'
# MAGIC                 THEN get_json_object(CAST(monetary_components AS STRING), '$.taxableAmount')::DOUBLE
# MAGIC                      / ROUND(DATEDIFF(end_date, start_date) / 30.45)::DOUBLE
# MAGIC             ELSE get_json_object(CAST(monetary_components AS STRING), '$.taxableAmount')::DOUBLE
# MAGIC         END AS taxable_amount
# MAGIC     FROM furlenco_silver.furbooks_evolve.revenue_recognitions
# MAGIC     WHERE accountable_entity_type = 'PLAN'
# MAGIC       AND state NOT IN ('CANCELLED', 'INVALIDATED')
# MAGIC     QUALIFY ROW_NUMBER() OVER (PARTITION BY accountable_entity_id ORDER BY start_date DESC, end_date DESC) = 1
# MAGIC ),
# MAGIC
# MAGIC furbooks_rrs_plan AS (
# MAGIC     SELECT
# MAGIC         id                                                          AS rrs_id,
# MAGIC         start_date                                                  AS rrs_start_date,
# MAGIC         end_date                                                    AS rrs_end_date,
# MAGIC         ROUND(DATEDIFF(end_date, start_date) / 30.45)               AS rrs_tenure,
# MAGIC         get_json_object(CAST(monetary_components AS STRING), '$.taxableAmount')::DOUBLE AS rrs_taxable_amount
# MAGIC     FROM furlenco_silver.furbooks_evolve.revenue_recognition_schedules
# MAGIC     WHERE accountable_entity_type = 'PLAN'
# MAGIC       AND state NOT IN ('CANCELLED', 'INVALIDATED')
# MAGIC     QUALIFY ROW_NUMBER() OVER (PARTITION BY accountable_entity_id ORDER BY start_date DESC, end_date DESC) = 1
# MAGIC ),
# MAGIC
# MAGIC furbooks AS (
# MAGIC     SELECT *
# MAGIC     FROM furbooks_rr_plan AS rr
# MAGIC     LEFT JOIN furbooks_rrs_plan AS rrs
# MAGIC         ON rr.revenue_recognition_schedule_id = rrs.rrs_id
# MAGIC ),
# MAGIC
# MAGIC vas_table AS (
# MAGIC     SELECT
# MAGIC         id, state AS vas_state, entity_id, user_action_type,
# MAGIC         vas.type        AS vas_type,
# MAGIC         vas.start_date  AS vas_start_date,
# MAGIC         vas.end_date    AS vas_end_date,
# MAGIC         CASE WHEN ROUND(DATEDIFF(end_date, start_date) / 30.45) = 0
# MAGIC              THEN 1
# MAGIC              ELSE ROUND(DATEDIFF(end_date, start_date) / 30.45)
# MAGIC         END AS vas_tenure,
# MAGIC         -- [MIGRATED] nested json_extract_path_text → get_json_object with dot-path; ::float → ::DOUBLE
# MAGIC         COALESCE(
# MAGIC             get_json_object(CAST(payment_details AS STRING),  '$.payableAfterPaymentOffers.byCashPreTax'),
# MAGIC             get_json_object(CAST(pricing_details AS STRING),  '$.basePrice')
# MAGIC         )::DOUBLE AS byCashPreTax
# MAGIC     FROM furlenco_silver.order_management_systems_evolve.value_added_services AS vas
# MAGIC     WHERE entity_type = 'PLAN'
# MAGIC       AND vas.type = 'FURLENCO_CARE_PROGRAM'
# MAGIC       AND state <> 'CANCELLED'
# MAGIC     QUALIFY ROW_NUMBER() OVER (PARTITION BY entity_id, entity_type ORDER BY start_date DESC) = 1
# MAGIC ),
# MAGIC
# MAGIC final_output AS (
# MAGIC     -- [MIGRATED] Redshift EXCLUDE → Databricks EXCEPT via subquery wrapper.
# MAGIC     -- Also fixes alias self-reference (total_amount used vas_amount from same SELECT — not valid in Databricks).
# MAGIC     SELECT
# MAGIC         * EXCEPT (rrs_id, id, entity_id, accountable_entity_id, accountable_entity_type,
# MAGIC                   revenue_recognition_schedule_id, vertical, external_reference_type),
# MAGIC         (COALESCE(taxable_amount, 0) + COALESCE(vas_amount, 0)) AS total_amount
# MAGIC     FROM (
# MAGIC         SELECT
# MAGIC             cc.*, fbp.*, vas.*,
# MAGIC             CASE WHEN vas_start_date = rrs_start_date THEN byCashPreTax / vas_tenure END AS vas_amount
# MAGIC         FROM churn_calculation AS cc
# MAGIC         LEFT JOIN furbooks    AS fbp ON cc.plan_id     = fbp.accountable_entity_id
# MAGIC         LEFT JOIN vas_table   AS vas ON vas.entity_id  = cc.plan_id
# MAGIC     ) t
# MAGIC ),
# MAGIC
# MAGIC churn_table AS (
# MAGIC     SELECT
# MAGIC         -- [MIGRATED] TO_CHAR(col, 'Month-YYYY') → DATE_FORMAT(col, 'MMMM-yyyy')
# MAGIC         -- Note: Redshift pads month name to 9 chars; Databricks does not — output is cleaner
# MAGIC         DATE_FORMAT(item_pickup_date, 'MMMM-yyyy')    AS churn_month,
# MAGIC         DATE_TRUNC('month', item_pickup_date)          AS pickup_month,
# MAGIC         COUNT(DISTINCT user_id)                        AS user_count,
# MAGIC         SUM(total_amount)                              AS total_churn_revenue
# MAGIC     FROM final_output
# MAGIC     GROUP BY 1, 2
# MAGIC )
# MAGIC
# MAGIC SELECT churn_month, user_count, total_churn_revenue
# MAGIC FROM churn_table
# MAGIC ORDER BY pickup_month DESC;
