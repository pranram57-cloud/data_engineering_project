from pyspark.sql import SparkSession
from config import PIPELINE_CONFIG
from logger_utils import get_pipeline_logger

logger = get_pipeline_logger()

def init_spark():
    return SparkSession.builder \
    .appName("ExctractLoadStage") \
    .master("local[*]") \
    .getOrCreate()


def run_extract_load():
    spark = init_spark()
    logging.info("Pipeline Step 1: Starting Extract & Load stage .")


    for file_info in PIPELINE_CONFIG["file_sources"]:
        try:
            logger.info(f"Extracting file from path: {file_info['source_path']}")

            if file_info["format"] == "csv":
                df = spark.read.csv(file_info["source_path"], header=True, inferSchema=True)
            elif file_info["format"] == "json":
                df = spark.read.json(file_info["source_path"])


            row_count = df.count()
            if row_count == 0:
                logger.warning(f"Data Qaulity Alert :Source {file_info['target_name']} is empty.")
            else:
                logger.info(f"Ingested {row_count} rows for {file_info['target_name']}.")

    
            target_path = f"{PIPELINE_CONFIG['target_storage']['raw_zone']}{file_info['target_name']}"
            df.write.mode("overwrite").parquet(target_path)
            logger.info(f"Successfully landed raw Parquet file at: {target_path}")
            
        except Exception as e:
            logger.error(f"Failed to process file source {file_info['source_path']}. Error: {str(e)}")

    for db_info in PIPELINE_CONFIG["database_sources"]:
        try:
            logger.info(f"Connecting to Database: {db_info['database_name']} on port {db_info['port']}")
        except Exception as e:
            logger.error(f"Database extraction failed for {db_info['table']}: {str(e)}")

if __name__ == "__main__":
    run_extract_load()