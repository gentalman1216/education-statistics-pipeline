"""pytest 全局配置：将项目根目录加入 sys.path，使各模块可按包形式导入。"""
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
