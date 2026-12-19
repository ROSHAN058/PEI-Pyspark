
import sys
from pei_ecommerce.common.TaskParmsParser import TaskParmsParser
from pei_ecommerce.common.exceptions import ConfigError
from pei_ecommerce.common.utils import load_config

from pei_ecommerce.common.logging_utils import get_logger

logger = get_logger(__name__)

class CommonParmsParser(TaskParmsParser):
    def __init__(self):
        self.config = load_config()
        required_params = self.GetJobsParms()
        self.env = required_params['env']
        self.layer = required_params['layer']
        self.dataset_key = required_params['source_name']
        self.catalog = self.config["catalog"][self.env]
        self.schemas = self.config["schemas"][self.layer]
        if self.layer=="bronze":
            self.source_landing_path = self.config["source_landing_path"][self.env]
            self.source_config = self.config["file_sources"][self.dataset_key]
            self.target__table = f"{self.catalog}.{self.schemas}.{self.config['tables'].get(f'{self.layer}_{self.dataset_key}', f'raw_{self.dataset_key}')}"
            self.write_mode = self.config.get("transformations", {}).get("write_mode", "append")
                  
        elif self.layer=="silver":
            self.raw_source_table = f"{self.catalog}.{self.config['schemas']['bronze']}.{self.config['tables'].get(f'bronze_{self.dataset_key}', f'raw_{self.dataset_key}')}"
            self.target__table = f"{self.catalog}.{self.schemas}.{self.config['tables'].get(f'{self.layer}_{self.dataset_key}')}"
            self.write_mode = "overwrite"

        elif self.layer=="gold":
            self.silver_source_table = f"{self.catalog}.{self.config['schemas']['silver']}.{self.config['tables'].get('silver_order_info', 'order_information')}"
            self.target__table = f"{self.catalog}.{self.schemas}.{self.config['tables'].get(f'{self.layer}_{self.dataset_key}', self.dataset_key)}"
            self.gold_agg_profit_source_table = self.config.get("tables", {}).get("gold_agg_profit", "agg_profit")
            self.write_mode = "overwrite"

        self.enable_cdf = self.config.get("transformations", {}).get("enable_bronze_cdf", True)
        logger.info(f"SparkSession initialized for environment: {self.env}")
        logger.info(f"Environment configuration loaded: {self.dataset_key}")
        
        
    
    def GetJobsParms(self) -> dict[str, str]:
        Job_named_parameters=sys.argv[1:]
        super().__init__(Job_named_parameters)
        logger.info(f"Job named parameters: {Job_named_parameters}")
        params=super().parse()
        logger.info(f"Parsed parameters: {params}")
        env = params.get("env")
        layer = params.get("layer", "bronze")
        source_name = params.get("source_name")

        required_params = {
            "env": env,
            "layer": layer,
            "source_name": source_name,
        }
        missing_params = [k for k, v in required_params.items() if not v or not str(v).strip()]
        if missing_params:
            raise ConfigError(
                f"Missing required job parameter(s): {missing_params}. "
                f"Received parameters: {params}"
            )
        return required_params
    