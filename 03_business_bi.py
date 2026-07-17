from pyspark.sql import SparkSession
from config import PIPELINE_CONFIG
from logger_utils import get_pipeline_logger

logger = get_pipeline_logger()

def run_business_transformations():
    spark = SparkSession.builder.appName("BusinessLogicStage").master("local[*]").getOrCreate()
    logger.info("Pipeline Step 3: Starting Business Transformations stage.")
    
    clean_zone = PIPELINE_CONFIG["target_storage"]["clean_zone"]
    analytical_zone = PIPELINE_CONFIG["target_storage"]["analytical_zone"]
    
    try:

        users_df = spark.read.parquet(f"{clean_zone}users")
        events_df = spark.read.parquet(f"{clean_zone}events")

        users_df.createOrReplaceTempView("clean_users")
        events_df.createOrReplaceTempView("clean_events")
        
        logger.info("Executing analytical business transformations via PySpark SQL query environment.")
        metrics_df = spark.sql("""
            SELECT 
                u.country,
                e.event_type,
                COUNT(e.event_id) as total_events,
                COUNT(DISTINCT u.user_id) as unique_active_users
            FROM clean_events e
            INNER JOIN clean_users u ON e.user_id = u.user_id
            GROUP BY u.country, e.event_type
            ORDER BY total_events DESC
        """)
        

        target_path = f"{analytical_zone}country_engagement_metrics"
        metrics_df.write.mode("overwrite").parquet(target_path)
        logger.info(f"Analytical metrics successfully generated and saved to: {target_path}")
        
    except Exception as e:
        logger.error(f"Pipeline failure encountered during business transformation layer: {str(e)}")

if __name__ == "__main__":
    run_business_transformations()