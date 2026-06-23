# Databricks notebook source
# MAGIC %sql
# MAGIC
# MAGIC
# MAGIC
# MAGIC with final_value_for_churn as (
# MAGIC SELECT 
# MAGIC      churn_flag, transaction_type, date_trunc('month', pickup_date)::date as termination_date, 
# MAGIC         COUNT(DISTINCT CASE WHEN post_ctd_pickup_days > 0 THEN fur_id END) as usr_cnt_post_ctd,
# MAGIC         -- COUNT(DISTINCT CASE WHEN post_ctd_pickup_days > 3 THEN fur_id END) as fur_cnt_post_ctd_3,
# MAGIC         COUNT(DISTINCT CASE WHEN post_ctd_pickup_days <= 0 THEN fur_id END) as usr_cnt_in_ctd,
# MAGIC         COUNT(DISTINCT user_id) as total_usr_cnt_by_churn_flag
# MAGIC        
# MAGIC FROM 
# MAGIC     furlenco_gold.analytics.rental_churn_query as t  
# MAGIC where 1=1 
# MAGIC -- and transaction_type <> 'rent_to_purchase_item'
# MAGIC GROUP BY ALL 
# MAGIC )
# MAGIC SELECT *, 
# MAGIC     sum(total_usr_cnt_by_churn_flag) over(partition by termination_date) as total_usr_cnt
# MAGIC FROM final_value_for_churn
# MAGIC ORDER BY termination_date desc, churn_flag, transaction_type
# MAGIC
# MAGIC
# MAGIC
