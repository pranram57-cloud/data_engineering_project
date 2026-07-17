from pyspark.sql import SparkSession
import pyspark.sql.functions as F
from config import PIPELINE_CONFIG
from logger_utils import get_pipeline_logger

logger = get_pipeline_logger()

def apply_text_cleanup(df, column_name):
    """Trims extra spaces and forces string data types to lowercase."""
    return df.withColumn(column_name, F.lower(F.trim(F.col(column_name))))

def apply_date_standardization(df, column_name):
    """Casts string values into official date formats."""
    return df.withColumn(column_name, F.to_date(F.col(column_name)))

def run_clean_enhance():
    spark = SparkSession.builder.appName("CleanEnhanceStage").master("local[*]").getOrCreate()
    logger.info("Pipeline Step 2: Starting Clean & Enhance stage.")
    
    raw_zone = PIPELINE_CONFIG["target_storage"]["raw_zone"]
    clean_zone = PIPELINE_CONFIG["target_storage"]["clean_zone"]
    
  
    datasets = ["users", "events"]
    
    for dataset in datasets:
        try:
            df = spark.read.parquet(f"{raw_zone}{dataset}")
            logger.info(f"Processing raw dataset: {dataset}")
            

            for col_name, data_type in df.dtypes:

                if data_type == "string" and not col_name.endswith("date"):
                    df = apply_text_cleanup(df, col_name)
                    
  
                if col_name.endswith("_date") or col_name == "timestamp":
                    df = apply_date_standardization(df, col_name)
            

            output_path = f"{clean_zone}{dataset}"
            df.write.mode("overwrite").parquet(output_path)
            logger.info(f"Successfully processed and wrote cleaned dataset to: {output_path}")
            
        except Exception as e:
            logger.error(f"Error handling cleaning operations for dataset {dataset}: {str(e)}")

if __name__ == "__main__":
    run_clean_enhance()