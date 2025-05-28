import logging

logger = logging.getLogger(__name__)
logger.setLevel(logging.INFO) # 如果需要更详细的输出，可以设置为 DEBUG
log_formatter = logging.Formatter('%(asctime)s - %(filename)s - %(funcName)s - Line %(lineno)d - %(levelname)s - %(message)s')

# 添加一个流处理器以输出到控制台 (对 pytest 输出很有用)
stream_handler = logging.StreamHandler()
stream_handler.setFormatter(log_formatter)
if not logger.handlers: # 如果模块被重新加载或 fixture 多次运行，避免添加多个处理器
    logger.addHandler(stream_handler)