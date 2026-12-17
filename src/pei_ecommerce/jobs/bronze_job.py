
from collections.abc import Sequence
import sys
from pei_ecommerce.common.TaskParmsParser import TaskParmsParser
from pei_ecommerce.common.exceptions import ConfigError
from pei_ecommerce.common.utils import load_config
from pei_ecommerce.common.utils import get_spark_session
from pei_ecommerce.common.logging_utils import get_logger

logger = get_logger(__name__)
class ConfigParser:
    def __init__(self,env:str,layer:str,source_file_name :str):
        self.config = load_config()
        self.env = env
        self.layer = layer
        self.dataset_key=source_file_name
        self.__spark = get_spark_session()
        self.catalog = self.config["catalog"][self.env ]
        self.schemas = self.config["schemas"][self.layer]
        self.source_landing_path = self.config["source_landing_path"][self.env ]
        self.source_config = self.config["file_sources"][self.dataset_key]
        self.write_mode = self.config.get("transformations", {}).get("write_mode", "append")
        self.enable_cdf = self.config.get("transformations", {}).get("enable_bronze_cdf", True)
        self.target_raw_bronze_table = f"{self.catalog}.{self.schemas}.{self.config['tables'].get(f'{self.layer}_{self.dataset_key}', f'raw_{self.dataset_key}')}"
        logger.info(f"SparkSession initialized for environment: {self.env}")
        logger.info(f"Environment configuration loaded: {self.dataset_key}")

    def run(self):
        from pei_ecommerce.transforms.bronze import ingest_raw_dataset

        self.__spark.sql(f"CREATE SCHEMA IF NOT EXISTS {self.catalog}.{self.schemas}")

        return ingest_raw_dataset(
            spark=self.__spark,
            dataset_key=self.dataset_key,
            source_cfg=self.source_config,
            source_base_path=self.source_landing_path,
            target_table=self.target_raw_bronze_table,
            env=self.env,
            write_mode=self.write_mode,
            enable_cdf=self.enable_cdf,
        )

def main() -> None:
    Job_named_parameters=sys.argv[1:]
    logger.info(f"Job named parameters: {Job_named_parameters}")
    parser = TaskParmsParser(Job_named_parameters)
    params = parser.parse()
    logger.info(f"Parsed parameters: {params}")
    env = params.get("env")
    layer = params.get("layer", "bronze")
    source_file_name = params.get("source_file_name")

    required_params = {
        "env": env,
        "layer": layer,
        "source_file_name": source_file_name,
    }
    missing_params = [k for k, v in required_params.items() if not v or not str(v).strip()]
    if missing_params:
        raise ConfigError(
            f"Missing required job parameter(s): {missing_params}. "
            f"Received parameters: {params}"
        )

    ConfigParser(env=env, layer=layer, source_file_name=source_file_name).run()


if __name__ == "__main__":
    main()