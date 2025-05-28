import logging

logger = logging.getLogger(__name__)
logger.setLevel(logging.INFO) # Set to DEBUG for more verbose output if needed
log_formatter = logging.Formatter('%(asctime)s - %(filename)s - %(funcName)s - Line %(lineno)d - %(levelname)s - %(message)s')

# Add a stream handler to output to console (useful for pytest output)
stream_handler = logging.StreamHandler()
stream_handler.setFormatter(log_formatter)
if not logger.handlers: # Avoid adding multiple handlers if the module is reloaded or fixture runs multiple times
    logger.addHandler(stream_handler)