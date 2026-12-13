from pei_ecommerce.common.utils import load_config
from pei_ecommerce.common.utils import get_spark_session
spark = get_spark_session()
config= load_config("dev")

class BronzeJob:
    def __init__(self, config: dict):
        self.config = config


