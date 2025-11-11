"""
Log Parser Module
Provides log file reading and parsing functionality
"""

import asyncio
import re
from typing import Generator, AsyncGenerator, Dict, Any, Optional

# Custom exception classes
class InvalidLogFormatError(Exception):
    def __init__(self, message: str, line: str = "") -> None:
        self.line = line
        super().__init__(f"{message}. Problematic line: {line}")

class FileReadError(Exception):
    def __init__(self, message: str, filename: str = "") -> None:
        self.filename = filename
        super().__init__(f"{message}. Filename: {filename}")

# Log format regular expression pattern
LOG_PATTERN = re.compile(r'^(?P<timestamp>\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}) - (?P<level>[A-Z]+) - (?P<message>.*)$')

class LogParser:
    
    def __init__(self, log_file: str) -> None:
        self.log_file = log_file
    
    def parse_line(self, line: str) -> Dict[str, str]:
     
        match = LOG_PATTERN.match(line.strip())
        if not match:
            raise InvalidLogFormatError("Invalid log format", line)
        
        return match.groupdict()
    
    def read_logs(self) -> Generator[str, None, None]:
    
        try:
            with open(self.log_file, 'r', encoding='utf-8') as file:
                for line in file:
                    yield line.rstrip('\n')
        except FileNotFoundError:
            raise FileReadError(f"File not found", self.log_file)
        except PermissionError:
            raise FileReadError(f"Permission denied", self.log_file)
        except Exception as e:
            raise FileReadError(f"Error reading file: {str(e)}", self.log_file)
    
    def parse_logs(self) -> Generator[Dict[str, str], None, None]:
       
        for line in self.read_logs():
            try:
                parsed_line = self.parse_line(line)
                yield parsed_line
            except InvalidLogFormatError:
                # For malformed log lines, you can choose to skip or record
                yield {'timestamp': '', 'level': 'UNKNOWN', 'message': line}
    
    async def read_logs_async(self) -> AsyncGenerator[str, None]:
       
        try:
            # Use thread pool executor to read file asynchronously
            loop = asyncio.get_event_loop()
            
            # Synchronously open file and read all lines
            def read_file():
                with open(self.log_file, 'r', encoding='utf-8') as file:
                    return file.readlines()
            
            # Execute file reading asynchronously in thread pool
            lines = await loop.run_in_executor(None, read_file)
            
            # Asynchronously generate each line
            for line in lines:
                # Add a small delay to ensure asynchronous behavior
                await asyncio.sleep(0)
                yield line.rstrip('\n')
        except FileNotFoundError:
            raise FileReadError(f"File not found", self.log_file)
        except PermissionError:
            raise FileReadError(f"Permission denied", self.log_file)
        except Exception as e:
            raise FileReadError(f"Error reading file: {str(e)}", self.log_file)
    
    async def parse_logs_async(self) -> AsyncGenerator[Dict[str, str], None]:
     
        async for line in self.read_logs_async():
            try:
                parsed_line = self.parse_line(line)
                yield parsed_line
            except InvalidLogFormatError:
                # For malformed log lines, you can choose to skip or record
                yield {'timestamp': '', 'level': 'UNKNOWN', 'message': line}

# Helper function: Detect log level
def detect_log_level(text: str) -> Optional[str]:
   
    levels = ['ERROR', 'WARNING', 'INFO', 'DEBUG', 'CRITICAL', 'FATAL']
    for level in levels:
        if level in text:
            return level
    return None

# Helper function: Format log output for highlighting
def format_log_line(log_line: Dict[str, str]) -> str:
   
    level = log_line['level']
    timestamp = log_line['timestamp']
    message = log_line['message']
    
    # ANSI color codes
    COLORS = {
        'ERROR': '\033[91m',  # Red
        'WARNING': '\033[93m',  # Yellow
        'INFO': '\033[92m',  # Green
        'DEBUG': '\033[94m',  # Blue
        'CRITICAL': '\033[95m',  # Purple
        'FATAL': '\033[95m',  # Purple
        'UNKNOWN': '\033[90m',  # Gray
        'RESET': '\033[0m'  # Reset color
    }
    
    color = COLORS.get(level, COLORS['UNKNOWN'])
    reset = COLORS['RESET']
    
    if timestamp:
        return f"{timestamp} - {color}{level}{reset} - {message}"
    else:
        return f"{color}{level}{reset} - {message}"