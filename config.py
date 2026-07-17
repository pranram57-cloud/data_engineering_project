PIPELINE_CONFIG = {
    "file_sources": [
        {"source_path": "data/raw_users.csv", "format": "csv", "target_name": "users"},
        {"source_path": "data/raw_events.json", "format": "json", "target_name": "events"}
    ],
    "database_sources": [
        {"server": "localhost", "port": "5432", "database_name": "production_db", "table": "orders"}
    ],
    "kafka_sources": [
        {"bootstrap_servers": "localhost:9092", "topic": "clickstream", "target_name": "clicks"}
    ],
    "target_storage": {
        "raw_zone": "storage/raw/",
        "clean_zone": "storage/clean/",
        "analytical_zone": "storage/analytical/"
    }
}