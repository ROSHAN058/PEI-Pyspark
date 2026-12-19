"""Silver layer job entry point (`pei-silver`) supporting customers, products, orders, and order_info."""

from __future__ import annotations

from pei_ecommerce.common.logging_utils import get_logger
from pei_ecommerce.common.utils import get_spark_session
from pei_ecommerce.jobs.base_job import CommonParmsParser
from pei_ecommerce.transforms.silver import run_silver

logger = get_logger(__name__)


class SilverJob(CommonParmsParser):
    def __init__(self):
        super().__init__()
        self.__spark = get_spark_session()

    def _silver_table(self, dataset: str) -> str:
        table = self.config["tables"].get(f"silver_{dataset}", f"enriched_{dataset}")
        return f"{self.catalog}.{self.schemas}.{table}"

    def enrich_silver_data(self):
        self.__spark.sql(f"CREATE SCHEMA IF NOT EXISTS {self.catalog}.{self.schemas}")

        # `order_info` reads from Silver enriched_orders + enriched_customers + enriched_products
        is_order_info = self.dataset_key.lower().strip() == "order_info"
        source_table = self._silver_table("orders") if is_order_info else self.raw_source_table
        decimals = self.config.get("transformations", {}).get("profit_decimal_places", 2)
        date_format = self.config.get("transformations", {}).get("date_format", "yyyy-MM-dd")

        return run_silver(
            spark=self.__spark,
            source_table=source_table,
            target_table=self.target__table,
            source_name=self.dataset_key,
            customers_table=self._silver_table("customers") if is_order_info else None,
            products_table=self._silver_table("products") if is_order_info else None,
            profit_decimals=decimals,
            date_format=date_format,
        )


def main() -> None:
    job = SilverJob()
    job.enrich_silver_data()


if __name__ == "__main__":
    main()
