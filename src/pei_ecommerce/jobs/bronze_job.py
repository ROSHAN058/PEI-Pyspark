from pei_ecommerce.jobs.base_job import CommonParmsParser
from pei_ecommerce.common.utils import get_spark_session
from pei_ecommerce.common.logging_utils import get_logger


logger = get_logger(__name__)

class BronzeJob(CommonParmsParser):
    def __init__(self):
        super().__init__()
        self.__spark=get_spark_session()

    
    def bronze_ingestion(self):
        from pei_ecommerce.transforms.bronze import  ingest_raw_dataset

        self.__spark.sql(f"CREATE SCHEMA IF NOT EXISTS {self.catalog}.{self.schemas}")

        return ingest_raw_dataset(
            spark=self.__spark,
            dataset_key=self.dataset_key,
            source_cfg=self.source_config,
            source_base_path=self.source_landing_path,
            target_table=self.target__table,
            env=self.env,
            write_mode=self.write_mode,
            enable_cdf=self.enable_cdf,
        )



def main() -> None:
    job = BronzeJob()
    job.bronze_ingestion()


if __name__ == "__main__":
    main()
