"""
Log Analysis Module
Provides log statistics and analysis functionality
"""

import asyncio
import collections
from typing import Dict, List, Any, Counter
from collections import Counter

from parser_module import LogParser, format_log_line
from decorators import measure_time, AsyncTimed

class LogAnalyzer:
    def __init__(self, log_parser: LogParser, keywords: List[str] = None) -> None:
        self.log_parser = log_parser
        self.keywords = keywords or ['ERROR', 'WARNING', 'INFO']
        
        # Statistics data
        self.level_counter = Counter[str]()
        self.error_messages = Counter[str]()
        self.keyword_occurrences = {keyword: 0 for keyword in self.keywords}
        self.total_lines = 0
        self.processed_lines = 0
    
    def reset_statistics(self) -> None:
        self.level_counter = Counter[str]()
        self.error_messages = Counter[str]()
        self.keyword_occurrences = {keyword: 0 for keyword in self.keywords}
        self.total_lines = 0
        self.processed_lines = 0
    
    @measure_time
    def analyze_logs_sync(self) -> Dict[str, Any]:
        self.reset_statistics()
        
        for log_entry in self.log_parser.parse_logs():
            self._process_log_entry(log_entry)
        
        return self.get_statistics()
    
    @AsyncTimed
    async def analyze_logs_async(self) -> Dict[str, Any]:
        self.reset_statistics()
        async for log_entry in self.log_parser.parse_logs_async():
            self._process_log_entry(log_entry)
        return self.get_statistics()
    
    def _process_log_entry(self, log_entry: Dict[str, str]) -> None:
        self.total_lines += 1
        
        # Update log level statistics
        level = log_entry['level']
        self.level_counter[level] += 1
        
        # Check for keyword occurrences
        message = log_entry['message']
        for keyword in self.keywords:
            if keyword in message or keyword in level:
                self.keyword_occurrences[keyword] += 1
        
        # If error level, record error message
        if level in ['ERROR', 'CRITICAL', 'FATAL']:
            # Extract first 50 characters of error message as key
            error_key = message[:50] + ('...' if len(message) > 50 else '')
            self.error_messages[error_key] += 1
        
        self.processed_lines += 1
    
    def get_statistics(self) -> Dict[str, Any]:
        return {
            'total_lines': self.total_lines,
            'processed_lines': self.processed_lines,
            'level_statistics': dict(self.level_counter),
            'keyword_occurrences': self.keyword_occurrences,
            'top_error_messages': dict(self.error_messages.most_common(5)),
            'error_count': sum(self.level_counter[level] for level in ['ERROR', 'CRITICAL', 'FATAL']),
            'warning_count': self.level_counter.get('WARNING', 0),
            'info_count': self.level_counter.get('INFO', 0)
        }
    
    def print_statistics(self) -> None:
        stats = self.get_statistics()
        
        print("\n=== Log Statistics ===")
        print(f"Total lines: {stats['total_lines']}")
        print(f"Processed lines: {stats['processed_lines']}")
        print("\nLog level statistics:"),
        for level, count in stats['level_statistics'].items():
            print(f"  {level}: {count}")
        
        print("\nKeyword occurrences:"),
        for keyword, count in stats['keyword_occurrences'].items():
            print(f"  {keyword}: {count}")
        
        print("\nMost common error messages:")
        if stats['top_error_messages']:
            for i, (message, count) in enumerate(stats['top_error_messages'].items(), 1):
                print(f"  {i}. [{count} occurrences] {message}")
        else:
            print("  No error messages")
    
    async def monitor_logs_async(self, interval: int = 5) -> None:
        """
        Asynchronous monitoring
        """
        self.reset_statistics()
        
        # Start periodic statistics output task
        stats_task = asyncio.create_task(self._print_stats_periodically(interval))
        
        try:
            # Process log lines asynchronously
            async for log_entry in self.log_parser.parse_logs_async():
                # Process log entry
                self._process_log_entry(log_entry)
                
                # Highlight lines containing keywords
                if any(keyword in log_entry['message'] or keyword in log_entry['level'] 
                       for keyword in self.keywords):
                    print(format_log_line(log_entry))
        finally:
            # Cancel statistics task
            stats_task.cancel()
            try:
                await stats_task
            except asyncio.CancelledError:
                pass
            
            # Output final statistics
            print("\n=== Monitoring finished, final statistics ===")
            self.print_statistics()
    
    async def _print_stats_periodically(self, interval: int) -> None:
        try:
            while True:
                await asyncio.sleep(interval)
                if self.processed_lines > 0:
                    print("\n--- Periodic statistics ---")
                    self.print_statistics()
        except asyncio.CancelledError:
            pass
    
    # Multi-threaded version of analysis functionality can be implemented in main.py using ThreadPoolExecutor
    
    def search_keywords(self, text: str) -> List[str]:
        found_keywords = []
        for keyword in self.keywords:
            if keyword in text:
                found_keywords.append(keyword)
        return found_keywords

# Performance comparison functionality
def compare_analysis_results(sync_result: Dict[str, Any], async_result: Dict[str, Any]) -> Dict[str, Any]:
    sync_time = sync_result.get('execution_time', 0)
    async_time = async_result.get('execution_time', 0)
    
    # Calculate performance improvement
    speedup = sync_time / async_time if async_time > 0 else 0
    
    return {
        'sync_time': sync_time,
        'async_time': async_time,
        'speedup': speedup,
        'sync_lines': sync_result.get('total_lines', 0),
        'async_lines': async_result.get('total_lines', 0),
        'line_count_match': sync_result.get('total_lines', 0) == async_result.get('total_lines', 0),
        'level_counts_match': sync_result.get('level_statistics', {}) == async_result.get('level_statistics', {})
    }

# Print performance comparison results
def print_performance_comparison(comparison: Dict[str, Any]) -> None:
    print("\n=== Performance Comparison Analysis ===")
    print(f"Synchronous processing time: {comparison['sync_time']:.6f} seconds")
    print(f"Asynchronous processing time: {comparison['async_time']:.6f} seconds")
    print(f"Performance improvement: {comparison['speedup']:.2f}x")
    print(f"Synchronous lines processed: {comparison['sync_lines']}")
    print(f"Asynchronous lines processed: {comparison['async_lines']}")
    print(f"Line count match: {'✓' if comparison['line_count_match'] else '✗'}")
    print(f"Level statistics match: {'✓' if comparison['level_counts_match'] else '✗'}")