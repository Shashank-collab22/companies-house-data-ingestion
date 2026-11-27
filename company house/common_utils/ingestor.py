import json
import requests
from pyspark.sql import functions as F
from common_utils.logging import get_logger

logger = get_logger("companyhouse-ingestion")

def read_config(config_path):

    logger.info("Reading configuration from %s", config_path)

    with open(config_path, "r") as f:
        config = json.load(f)

    logger.info("Configuration loaded successfully")

    return config


def fetch_data(url, api_key, timeout, params=None):

    try:

        response = requests.get(
            url,
            auth=(api_key, ""),
            params=params,
            timeout=timeout
        )

        if response.status_code == 200:
            return response.json()

        else:
            logger.error(
                "API request failed | Status: %s | URL: %s",
                response.status_code,
                url
            )

            raise RuntimeError(
                f"API request failed: {response.status_code}"
            )

    except requests.exceptions.Timeout:
        logger.error("API request timed out: %s", url)
        raise RuntimeError("API request timed out")

    except requests.exceptions.ConnectionError:
        logger.error("API connection failed: %s", url)
        raise RuntimeError("API connection failed")

    except requests.exceptions.RequestException as e:
        logger.error("API request error: %s", e)
        raise RuntimeError(f"API request error: {e}")



    
def fetch_paginated_data(
    url, api_key, timeout, items_per_page, total_count_key
):

    pages = []
    start_index = 0

    while True:

        params = {
            "items_per_page": items_per_page,
            "start_index": start_index
        }

        data = fetch_data(url, api_key, timeout, params)

        pages.append(data)

        items = data.get("items", [])
        total_count = data[total_count_key]

        start_index += len(items)

        if start_index >= total_count:
            break

        if not items:
            raise RuntimeError("Unexpected empty page")

    return pages



def ingest_dataset(source_config, dataset_config, api_key):

    records = []

    for company_number in source_config["companies"]:

        url = source_config["base_url"] + dataset_config["endpoint"].format(
            company_number=company_number
        )

        if dataset_config["pagination"]:

            pages = fetch_paginated_data(
                url=url,
                api_key=api_key,
                timeout=source_config["timeout"],
                items_per_page=dataset_config["items_per_page"],
                total_count_key=dataset_config["total_count_key"]
            )

            start_index = 0

            for page in pages:

                records.append({
                    "company_number": company_number,
                    "start_index": start_index,
                    "raw_json": json.dumps(page)
                })

                start_index += len(page.get("items", []))

        else:

            data = fetch_data(
                url=url,
                api_key=api_key,
                timeout=source_config["timeout"]
            )

            records.append({
                "company_number": company_number,
                "raw_json": json.dumps(data)
            })

        logger.info("Successfully retrieved company %s", company_number)

    return records



def create_dataframe(spark, records):

    df = spark.createDataFrame(records)

    df = df.withColumn(
        "ingestion_timestamp",
        F.current_timestamp()
    )

    return df

def write_delta(df, target_config, dataset_config):

    table_name = (
        f"{target_config['catalog']}."
        f"{target_config['schema']}."
        f"{dataset_config['target_table']}"
    )

    df.write \
        .format(target_config["format"]) \
        .mode(target_config["write_mode"]) \
        .saveAsTable(table_name)

    logger.info("Successfully written to %s", table_name)