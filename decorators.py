"""
Decorators Module
Provides decorators for logging function calls and measuring execution time
"""

import time
import functools
import logging
from typing import Callable, Any, TypeVar, cast

# Configure logger
logging.basicConfig(level=logging.INFO,
                    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s')
logger = logging.getLogger('decorators')

# Define generic type for preserving function signature
F = TypeVar('F', bound=Callable[..., Any])

def log_function_call(func: F) -> F:
    @functools.wraps(func)
    def wrapper(*args: Any, **kwargs: Any) -> Any:
        logger.info(f"Calling function: {func.__name__}")
        logger.info(f"Arguments: args={args}, kwargs={kwargs}")
        try:
            result = func(*args, **kwargs)
            logger.info(f"Function {func.__name__} executed successfully")
            return result
        except Exception as e:
            logger.error(f"Function {func.__name__} execution failed: {str(e)}")
            raise
    return cast(F, wrapper)

def measure_time(func: F) -> F:
    @functools.wraps(func)
    def wrapper(*args: Any, **kwargs: Any) -> Any:
        start_time = time.time()
        result = func(*args, **kwargs)
        end_time = time.time()
        execution_time = end_time - start_time
        logger.info(f"Function {func.__name__} execution time: {execution_time:.6f} seconds")
            # If result is a dictionary, add execution time information
        if isinstance(result, dict):
            result['execution_time'] = execution_time
        return result
    return cast(F, wrapper)

def AsyncTimed(func: F) -> F:
    @functools.wraps(func)
    async def wrapper(*args: Any, **kwargs: Any) -> Any:
        start_time = time.time()
        result = await func(*args, **kwargs)
        end_time = time.time()
        execution_time = end_time - start_time
        logger.info(f"Async function {func.__name__} execution time: {execution_time:.6f} seconds")
            # If result is a dictionary, add execution time information
        if isinstance(result, dict):
            result['execution_time'] = execution_time
        return result
    return cast(F, wrapper)