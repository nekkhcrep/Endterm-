"""
Asynchronous Log Monitoring and Analysis System - Main Program
Provides command line interface and main program entry point
"""

import os
import sys
import asyncio
import time
import argparse
from concurrent.futures import ThreadPoolExecutor
from parser_module import LogParser
from analyzer import LogAnalyzer
from decorators import measure_time

def parse_arguments():
    parser = argparse.ArgumentParser(description='Log Analyzer')
    parser.add_argument('--file', '-f', help='Log file path')
    parser.add_argument('--keywords', '-k', default='ERROR,WARNING,INFO')
    parser.add_argument('--threaded', action='store_true')
    parser.add_argument('--compare', action='store_true')
    parser.add_argument('--multi-file', action='store_true')
    return parser.parse_args()



@measure_time
async def analyze_with_async_threads(log_parser, keywords, num_threads=4):
    """Async + Threads hybrid approach for log processing"""
    # Read all log lines asynchronously
    all_logs = [line async for line in log_parser.read_logs_async()]
    
    # Create thread pool executor
    executor = ThreadPoolExecutor(max_workers=num_threads)
    loop = asyncio.get_running_loop()
    
    # Split log lines into multiple chunks
    chunk_size = max(1, len(all_logs) // num_threads)
    chunks = [all_logs[i:i+chunk_size] for i in range(0, len(all_logs), chunk_size)]
    
    # Define function to process a single chunk in the thread pool
    def process_chunk(chunk):
        analyzer = LogAnalyzer(log_parser, keywords)
        for line in chunk:
            try:
                parsed_line = log_parser.parse_line(line)
                analyzer._process_log_entry(parsed_line)
            except Exception:
                # Handle invalid log lines
                analyzer._process_log_entry({'timestamp': '', 'level': 'UNKNOWN', 'message': line})
        return analyzer
    
    # Submit all chunks to the thread pool executor
    tasks = [loop.run_in_executor(executor, process_chunk, chunk) for chunk in chunks]
    
    # Wait for all tasks to complete
    analyzers = await asyncio.gather(*tasks)
    
    # Merge results
    combined = LogAnalyzer(log_parser, keywords)
    for analyzer in analyzers:
        combined.level_counter.update(analyzer.level_counter)
        combined.keyword_occurrences.update(analyzer.keyword_occurrences)
    combined.total_lines = len(all_logs)
    
    # Shutdown the thread pool
    executor.shutdown()
    
    return combined.get_statistics()

def run_sync_analysis(log_parser, keywords):
    analyzer = LogAnalyzer(log_parser, keywords)
    return analyzer.analyze_logs_sync()

async def compare_performances(log_parser, keywords):
    # Directly run multi-file comparison test
    await compare_multi_file_performance(keywords)


# Create example log file
def create_example_log_file(file_path, total_logs=5000000):
    import random
    from datetime import datetime, timedelta
    
    # Log level and message template
    log_levels = ['INFO', 'WARNING', 'ERROR', 'DEBUG', 'CRITICAL']
    level_weights = [50, 25, 15, 8, 2]  # Weight distribution
    message_templates = {
        'INFO': ['System started', 'User logged in', 'API request', 'Database query executed'],
        'WARNING': ['Slow response', 'Low disk space', 'Memory usage high', 'API timeout'],
        'ERROR': ['Connection failed', 'Authentication failed', 'Internal error', 'Resource not found'],
        'DEBUG': ['Processing item', 'Cache entry', 'Request headers', 'Response status'],
        'CRITICAL': ['CPU usage high', 'Database down', 'Out of memory', 'Security breach']
    }
    
    # basic time
    base_time = datetime(2025, 1, 15, 10, 0, 0)
    
    # Write logs to file
    with open(file_path, 'w', encoding='utf-8') as f:
        for i in range(total_logs):
            # Random time increment
            base_time += timedelta(seconds=random.randint(1, 60))
            
            # Select log level and message
            level = random.choices(log_levels, weights=level_weights, k=1)[0]
            message = random.choice(message_templates[level])
            
            # Write log line
            f.write(f"{base_time.strftime('%Y-%m-%d %H:%M:%S')} - {level} - {message}\n")


async def create_multiple_log_files(num_files=10, logs_per_file=50000):
    import shutil
    # Create test directory
    test_dir = "multi_log_test"
    if os.path.exists(test_dir):
        shutil.rmtree(test_dir)
    os.makedirs(test_dir)
    
    file_paths = []
    
    for i in range(num_files):
        file_path = os.path.join(test_dir, f"log_file_{i+1}.log")
        create_example_log_file(file_path, logs_per_file)
        file_paths.append(file_path)
    
    return file_paths

@measure_time
def analyze_single_file_sync(file_path, keywords):
    # Simple synchronous file analysis
    with open(file_path, 'r', encoding='utf-8') as f:
        lines = f.readlines()
    
    log_parser = LogParser(file_path)
    analyzer = LogAnalyzer(log_parser, keywords)
    
    for line in lines:
        try:
            parsed_log = log_parser.parse_line(line.strip())
            if parsed_log:
                analyzer._process_log_entry(parsed_log)
        except:
            pass
    
    stats = analyzer.get_statistics()
    stats['file_path'] = file_path
    return stats


@measure_time
def analyze_files_sync(file_paths, keywords):
    # Synchronous analysis of multiple files
    results = []
    for file_path in file_paths:
        results.append(analyze_single_file_sync(file_path, keywords))
    return results

@measure_time
async def analyze_files_async_threads(file_paths, keywords, num_threads_per_file=4):
    """Async + Threads hybrid approach for processing multiple files - Highly optimized version"""
    import multiprocessing
    cpu_count = multiprocessing.cpu_count()
    # For IO-intensive tasks, thread count can be set to 4 times the CPU cores
    optimal_threads = min(cpu_count * 4, len(file_paths) * 2)
    
    print(f"System CPU cores: {cpu_count}, Optimized threads: {optimal_threads}")
    
    # Create thread pool executor
    executor = ThreadPoolExecutor(max_workers=optimal_threads)
    loop = asyncio.get_running_loop()
    
    # Function to process a single file in a thread
    def process_single_file(file_path):
        """Process a single file synchronously in a thread"""
        try:
            log_parser = LogParser(file_path)
            analyzer = LogAnalyzer(log_parser, keywords)
            
            # Synchronously read and parse the file
            total_lines = 0
            for line in log_parser.read_logs():
                try:
                    parsed_line = log_parser.parse_line(line)
                    analyzer._process_log_entry(parsed_line)
                    total_lines += 1
                except Exception:
                    continue
            
            stats = analyzer.get_statistics()
            stats['file_path'] = file_path
            stats['total_lines'] = total_lines
            return stats
        except Exception as e:
            print(f"Error processing file {file_path}: {e}")
            return {'file_path': file_path, 'total_lines': 0, 'error': str(e)}
    
    # Submit all file processing tasks in parallel
    tasks = [loop.run_in_executor(executor, process_single_file, file_path) for file_path in file_paths]
    
    # Wait for all tasks to complete
    results = await asyncio.gather(*tasks)
    
    # Shutdown the thread pool
    executor.shutdown()
    
    return results



async def compare_multi_file_performance(keywords=None):
    """Async + Threads multi-file performance test (Optimized version)"""
    if keywords is None:
        keywords = ['ERROR', 'CRITICAL', 'WARNING']

    num_files = 20  # Significantly increase the number of files
    logs_per_file = 20000  # Reduce lines per file appropriately
    
    # Create test files
    print("\nCreating test files...")
    file_paths = await create_multiple_log_files(num_files=num_files, logs_per_file=logs_per_file)
    total_lines = num_files * logs_per_file  # Total lines to process
    print(f"Test files created, {num_files} files, approximately {total_lines:,} lines in total")
    
    # Warm-up phase: Ensure file system cache is loaded
    print("\nWarming up system cache...")
    for file_path in file_paths[:5]:  # Warm up only a few files
        with open(file_path, 'rb') as f:
            _ = f.read(1024)  # Read only a small portion
    
    # 1. Synchronous processing (process each file sequentially)
    print("\n1. Executing synchronous processing...")

    sync_start = time.time()
    sync_results = analyze_files_sync(file_paths, keywords)
    sync_time = time.time() - sync_start
    sync_lines_per_sec = total_lines / sync_time if sync_time > 0 else 0
    print(f"Synchronous processing completed: {sync_time:.4f}s")
    
    # 2. Async + Threads processing (process multiple files in parallel)
    print("\n2. Executing async + threads hybrid processing...")
    async_thread_start = time.time()
    async_thread_results = await analyze_files_async_threads(file_paths, keywords)
    async_thread_time = time.time() - async_thread_start
    async_thread_lines_per_sec = total_lines / async_thread_time if async_thread_time > 0 else 0
    print(f"Async + threads processing completed: {async_thread_time:.4f}s")
    
    # Calculate performance metrics
    async_thread_perf_improvement = sync_time / async_thread_time if async_thread_time > 0 else 0
    async_thread_time_reduction = (1 - async_thread_time/sync_time) * 100 if sync_time > 0 else 0
    async_thread_throughput_improvement = async_thread_lines_per_sec / sync_lines_per_sec if sync_lines_per_sec > 0 else 0
    
    # Check data consistency
    sync_total_lines = sum(r['total_lines'] for r in sync_results)
    async_thread_total_lines = sum(r['total_lines'] for r in async_thread_results)
    lines_matched = sync_total_lines == async_thread_total_lines
    
    # Results summary
    print("\n=== Performance Comparison Results ===")
    print(f"\nProcessing Time Comparison:")
    print(f"Synchronous: {sync_time:.4f}s")
    print(f"Async + Threads: {async_thread_time:.4f}s")
    
    print(f"\nThroughput Comparison (lines/second):")
    print(f"Synchronous: {sync_lines_per_sec:,.2f}")
    print(f"Async + Threads: {async_thread_lines_per_sec:,.2f}")
    
    print(f"\nPerformance Improvement (vs Synchronous):")
    print(f"Speed Improvement: {async_thread_perf_improvement:.2f}x")
    print(f"Time Reduction: {async_thread_time_reduction:.1f}%")
    print(f"Throughput Improvement: {async_thread_throughput_improvement:.2f}x")
    
    print(f"\nData Consistency Verification:")
    print(f"Lines Processed Match: {'✓' if lines_matched else '✗'}")
    print(f"Synchronous Total Lines: {sync_total_lines:,}")
    print(f"Async + Threads Total Lines: {async_thread_total_lines:,}")
    
    # Detailed conclusion
    if async_thread_perf_improvement > 1:
        print(f"\n🎉 Conclusion: In multi-file processing scenarios, the async + threads hybrid approach is {async_thread_perf_improvement:.2f}x faster than synchronous processing!")
        print(f"This fully demonstrates the advantage of parallel processing in IO-intensive multi-file operations.")
        print(f"Especially when processing multiple files, parallel IO operations can significantly reduce overall waiting time.")
        print(f"In practical applications, this parallel processing method is very valuable for log analysis, data batch processing, and other scenarios.")
    elif async_thread_perf_improvement > 0.8:
        print(f"\n📊 Conclusion: Under current test conditions, both methods have similar performance.")
        print(f"The async + threads hybrid approach performs {async_thread_perf_improvement:.2f}x compared to synchronous processing.")
        print(f"For larger file sets or in more complex IO scenarios, the advantages of parallel processing will be more obvious.")
    else:
        print(f"\n📝 Note: In the current test environment, synchronous processing performs better.")
        print(f"This may be related to file system cache, test file size, system resources, and other factors.")
        print(f"In actual production environments, for processing a large number of files, async + threads usually has better scalability.")
        print(f"For CPU-intensive file processing tasks, the advantages of multi-threading may not be obvious.")

# Main function
async def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--file', help='Log file path (single file analysis)')
    parser.add_argument('--keywords', default='ERROR,CRITICAL,WARNING', help='Keyword search list')
    parser.add_argument('--compare', action='store_true', help='Comparison test (optimized for multi-file comparison)')
    parser.add_argument('--multi-file', action='store_true', help='Multi-file parallel processing comparison test')
    args = parser.parse_args()
    
    keywords = [k.strip().upper() for k in args.keywords.split(',')]
    
    # Prioritize multi-file comparison test
    if args.multi_file or args.compare:
        print("\n📊 Multi-file Parallel Processing Performance Test")
        print("===========================")
        print("This test focuses on demonstrating the performance advantages of async + threads in multi-file processing scenarios")
        await compare_multi_file_performance(keywords)
        return

    # Single file analysis functionality remains unchanged
    if args.file:
        if not os.path.exists(args.file) and args.file == 'example.log':
            print(f"Creating example log file: {args.file}")
            create_example_log_file(args.file)

        log_parser = LogParser(args.file)
        analyzer = LogAnalyzer(log_parser, keywords)
        await analyzer.analyze_logs_async()
        analyzer.print_statistics()
    else:
        print("Please specify a log file path, or use the --multi-file parameter to run the multi-file comparison test")
        parser.print_help()

# Program entry point
if __name__ == "__main__":
    # Run main coroutine
    asyncio.run(main())