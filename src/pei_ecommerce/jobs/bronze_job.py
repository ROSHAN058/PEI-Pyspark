from pei_ecommerce.common.config import PipelineConfig
from pei_ecommerce.common.utils import get_spark_session
spark = get_spark_session()

class BronzeJob:
    def __init__(self, config: PipelineConfig):
        self.config = config


