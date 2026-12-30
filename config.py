"""第35题：教育统计指标采集存储与教育发展分析系统 —— 全局配置"""
from pathlib import Path

BASE_DIR = Path(__file__).resolve().parent
DATA_DIR = BASE_DIR / "data"
ARCHIVE_DIR = DATA_DIR / "archive"        # 原始响应/文件归档（对应HDFS归档区）
BAD_DIR = DATA_DIR / "bad"                # 脏数据隔离目录
CHECKPOINT_FILE = DATA_DIR / "api_checkpoint.json"
AUDIT_LOG = DATA_DIR / "collect_audit.log"

# 世界银行开放API（免费、无需Key，支持 format=json、date 区间、page 分页）
WB_API = "https://api.worldbank.org/v2/country/all/indicator/{indicator}"
START_YEAR = 2010
END_YEAR = 2024
PER_PAGE = 20000

# 课程设计聚焦的 6 个教育指标（世界银行 WDI 官方指标代码）
INDICATORS = {
    "SE.XPD.TOTL.GD.ZS": "政府教育支出占GDP百分比",
    "SE.PRM.ENRR": "小学入学率(毛入学率)",
    "SE.SEC.ENRR": "中学入学率(毛入学率)",
    "SE.TER.ENRR": "高等教育入学率(毛入学率)",
    "SE.PRM.CMPT.ZS": "小学完成率",
    "SE.ADT.1524.LT.ZS": "青年识字率(15-24岁)",
}

# Kafka
KAFKA_BOOTSTRAP = "localhost:9092"
TOPIC = "education-indicator-events"

# ClickHouse
CH_HOST = "localhost"
CH_PORT = 8123
CH_USER = "default"
CH_PASSWORD = ""
CH_DB = "education"
# 本机未起 Docker/ClickHouse 服务时的回退路径：使用 clickhouse_connect 官方内置的
# chdb（嵌入式 ClickHouse 引擎）接口，SQL 方言、表引擎与物化视图语义与真实服务一致。
CH_CHDB_PATH = str(BASE_DIR / "data" / "chdb_local")
CH_FORCE_CHDB = False   # 置 True 可强制走 chdb（用于无容器环境下的实机验证）

# Hive（可选，Docker Compose --profile hadoop 启动）
HIVE_HOST = "localhost"
HIVE_PORT = 10000
HDFS_NAMENODE = "http://localhost:9870"
