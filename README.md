# TikTok Play Store Reviews ETL Pipeline

## Project Overview
This project is an automated Data Engineering pipeline built with Apache Airflow and MongoDB. It processes a dataset of TikTok Google Play Store reviews, cleans the data, and loads it into a database for analysis.

## Technologies Used
* **Apache Airflow 3.1** (Task Orchestration & Data-Aware Scheduling)
* **Python / Pandas** (Data Transformation)
* **MongoDB** (NoSQL Database)
* **Docker** (Containerization)

## Pipeline Architecture
![img.png](screenshots/img.png)


The pipeline consists of two DAGs connected via Dataset Data-Aware Scheduling:

1. **Data Processing DAG (`1_process_reviews_data`)**:
   * Uses a `FileSensor` to wait for the raw CSV data.
   * Branches logic to handle empty vs. populated files.
   * Cleans the data within a TaskGroup (replaces nulls with `-` and strips emojis using Unicode categories).
   * Outputs a clean `processed_data.csv`.

2. **Database Load DAG (`2_load_to_mongodb`)**:
   * Triggered automatically when the processed dataset is updated.
   * Loads the clean records into a local MongoDB instance.

## Edge Case Testing (Branching Logic)
To ensure the resilience of the pipeline, the `check_file_empty` branching logic was explicitly tested simulating a data delivery failure. 
* A dummy 0-byte `tiktok_google_play_reviews.csv` file was fed to the sensor.
* **Result**: The `wait_for_file` sensor succeeded, but the pipeline intelligently routed execution to the `file_empty_log` BashOperator.
* The `data_processing` TaskGroup was correctly skipped, preventing Pandas from throwing `EmptyDataError` crashes. Furthermore, the empty run safely bypassed DAG 2, protecting the database from accidental wipes or corrupted state updates.

### Edge case (file empty)
![img_1.png](screenshots/img_1.png)

### Happy path
![img_2.png](screenshots/img_2.png)

## Final Aggregation Results
* **Top 5 comments:** Effectively captured the most frequent user interactions, including purely emoji-based reviews (which were successfully cleaned into empty strings).
![img_3.png](screenshots/img_3.png)



* **Content < 5 chars:** Successfully filtered out low-effort reviews.
![img_4.png](screenshots/img_4.png)



* **Average rating per day:** Grouped by day and converted standard dates to Unix timestamp format as requested.
![img_5.png](screenshots/img_5.png)