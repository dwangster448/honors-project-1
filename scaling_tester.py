import argparse
import sys
import subprocess
import os
import time
import numpy as np
import matplotlib.pyplot as plt
from collections import defaultdict

# --- Configuration Constants (Must match your setup) ---
HDFS_NAMENODE_HOST = "nn" 
HADOOP_STREAMING_JAR_PATH = "/hadoop-3.3.6/share/hadoop/tools/lib/hadoop-streaming-3.3.6.jar"
DEFAULT_MAPPER = "mapper.py"
DEFAULT_REDUCER = "reducer.py"
DEFAULT_PROTOBUF = "mr_messages_pb2.py"

# --- Utility Functions ---

def run_command(cmd):
    """Helper to run shell commands and check for errors."""
    try:
        subprocess.run(cmd, check=True, text=True, stdout=sys.stdout, stderr=sys.stderr)
    except subprocess.CalledProcessError as e:
        raise RuntimeError(f"Command failed: {' '.join(cmd)}") from e
    except FileNotFoundError:
        print(f"Error: Command '{cmd[0]}' not found. Is Docker/Docker Compose installed?")
        sys.exit(1)

def generate_and_upload_fixed_data(filename, size_mb, hdfs_path):
    """Generates and uploads a fixed-size dummy text file."""
    print(f"Generating local file '{filename}' with approx. {size_mb}MB...")
    
    words_per_mb = 1024 * 1024 / 10 
    total_words = int(words_per_mb * size_mb)
    MOCK_DICTIONARY = ["apple", "banana", "cherry", "date", "elderberry", "fig", "grape", "kiwi", "lemon", "mango"]
    
    with open(filename, 'w') as f:
        words_written = 0
        while words_written < total_words:
            line_words = [MOCK_DICTIONARY[np.random.randint(0, len(MOCK_DICTIONARY))] 
                          for _ in range(50)]
            f.write(" ".join(line_words) + "\n")
            words_written += len(line_words)
    
    print(f"Uploading file to HDFS: '{hdfs_path}'")
    run_command(["docker", "compose", "exec", HDFS_NAMENODE_HOST, "hdfs", "dfs", "-mkdir", "-p", os.path.dirname(hdfs_path)])
    run_command(["docker", "compose", "cp", filename, f"{HDFS_NAMENODE_HOST}:/tmp/scaling_input_file"])
    run_command(["docker", "compose", "exec", HDFS_NAMENODE_HOST, "hdfs", "dfs", "-put", "-f", "/tmp/scaling_input_file", hdfs_path])
    run_command(["docker", "compose", "exec", HDFS_NAMENODE_HOST, "rm", "/tmp/scaling_input_file"])
    print("Fixed input file ready.")

def submit_job_and_measure(input_path, output_path, map_tasks, reduce_tasks):
    """Submits a MapReduce job with specified tasks and returns its execution time."""
    print(f"\n--- Running Job: M={map_tasks}, R={reduce_tasks} ---")
    start_time = time.time()
    
    # Clean up previous output directory
    check_cmd = ["docker", "compose", "exec", HDFS_NAMENODE_HOST, "hdfs", "dfs", "-test", "-d", output_path]
    result = subprocess.run(check_cmd, capture_output=True)
    if result.returncode == 0: 
        run_command(["docker", "compose", "exec", HDFS_NAMENODE_HOST, "hdfs", "dfs", "-rm", "-r", "-skipTrash", output_path])

    # Copy scripts to namenode container for Distributed Cache
    run_command(["docker", "compose", "cp", DEFAULT_MAPPER, f"{HDFS_NAMENODE_HOST}:/tmp/{DEFAULT_MAPPER}"])
    run_command(["docker", "compose", "cp", DEFAULT_REDUCER, f"{HDFS_NAMENODE_HOST}:/tmp/{DEFAULT_REDUCER}"])
    run_command(["docker", "compose", "cp", DEFAULT_PROTOBUF, f"{HDFS_NAMENODE_HOST}:/tmp/{DEFAULT_PROTOBUF}"])

    # Build and execute the Hadoop streaming command
    hadoop_streaming_cmd = [
        "hadoop", "jar", HADOOP_STREAMING_JAR_PATH,
        "-D", f"mapred.map.tasks={map_tasks}",
        "-D", f"mapred.reduce.tasks={reduce_tasks}",
        "-files", f"/tmp/{DEFAULT_MAPPER},/tmp/{DEFAULT_REDUCER},/tmp/{DEFAULT_PROTOBUF}",
        "-input", input_path,
        "-output", output_path,
        "-cmdenv", "PYTHONPATH=.", 
        "-mapper", "'python3 mapper.py'",
        "-reducer", "'python3 reducer.py'"
    ]

    hadoop_streaming_full_cmd_str = " ".join(hadoop_streaming_cmd)
    full_exec_cmd = ["docker", "compose", "exec", HDFS_NAMENODE_HOST, "bash", "-c", hadoop_streaming_full_cmd_str]
    run_command(full_exec_cmd) 

    duration = time.time() - start_time
    print(f"Job completed in {duration:.2f} seconds.")
    return duration

# --- Main Test Runner ---

def run_scaling_test(task_configs, hdfs_input_path, profile):
    """Runs the test for all task configurations with better error handling."""
    timings = defaultdict(list)
    
    for map_tasks, reduce_tasks in task_configs:
        output_path = f"/user/scaling_test/output_{profile}_{map_tasks}_{reduce_tasks}"
        
        # Skip configurations that are likely to fail due to resource constraints
        if map_tasks > 6:  # Adjust based on your worker count
            print(f"Skipping M={map_tasks}, R={reduce_tasks} - too many map tasks for available workers")
            timings[map_tasks].append((reduce_tasks, None))
            continue
            
        try:
            print(f"\nAttempting: M={map_tasks}, R={reduce_tasks}")
            duration = submit_job_and_measure(
                input_path=hdfs_input_path, 
                output_path=output_path, 
                map_tasks=map_tasks, 
                reduce_tasks=reduce_tasks
            )
            timings[map_tasks].append((reduce_tasks, duration))
            
        except RuntimeError as e:
            error_msg = str(e)
            if "BlockMissingException" in error_msg or "137" in error_msg:
                print(f"Resource failure for M={map_tasks}, R={reduce_tasks} - skipping due to node/resource issues")
            else:
                print(f"Test failed for M={map_tasks}, R={reduce_tasks}. Error: {e}")
            timings[map_tasks].append((reduce_tasks, None))
            continue
            
    return timings

def plot_results(timings, fixed_size_mb, profile):
    """Plots the execution time vs. the number of total tasks."""
    # Create plots directory
    plots_dir = "performance_plots"
    os.makedirs(plots_dir, exist_ok=True)
    
    plt.figure(figsize=(10, 6))
    
    print("\n--- Scaling Summary ---")
    
    # Using Map Tasks on X-axis (common practice)
    map_tasks_list = sorted(timings.keys())
    
    # Calculate average time for each Map Task configuration
    avg_times = []
    for m in map_tasks_list:
        successful_runs = [t[1] for t in timings[m] if t[1] is not None]
        if successful_runs:
            avg_time = np.mean(successful_runs)
            avg_times.append(avg_time)
            print(f"Map Tasks: {m} (Avg of {len(successful_runs)} runs): {avg_time:.2f} s")
        else:
            avg_times.append(None)

    successful_map_tasks = [map_tasks_list[i] for i, t in enumerate(avg_times) if t is not None]
    successful_avg_times = [t for t in avg_times if t is not None]

    if successful_avg_times:
        plt.plot(successful_map_tasks, successful_avg_times, marker='o', linestyle='-', color='teal', linewidth=2)
        plt.title(f'MapReduce Scaling: Time vs. Map Tasks\n(Fixed Input: {fixed_size_mb} MB, Profile: {profile})', fontsize=14)
        plt.xlabel('Number of Map Tasks', fontsize=12)
        plt.ylabel('Average Execution Time (Seconds)', fontsize=12)
        plt.xticks(successful_map_tasks)
        plt.grid(True, linestyle='--', alpha=0.6)
        plt.tight_layout()
        
        # Save the plot
        plot_filename = f"scaling_performance_{profile}_M{max(successful_map_tasks) if successful_map_tasks else 0}.png"
        csv_filename = f"scaling_data_{profile}_M{max(successful_map_tasks) if successful_map_tasks else 0}.csv"
        
        plot_filepath = os.path.join(plots_dir, plot_filename)
        csv_filepath = os.path.join(plots_dir, csv_filename)
        
        plt.savefig(plot_filepath, dpi=300, bbox_inches='tight')
        print(f"Scaling plot saved as: {plot_filepath}")
        
        # Save CSV data
        with open(csv_filepath, 'w') as f:
            f.write("map_tasks,reduce_tasks,execution_time_seconds\n")
            for map_tasks in map_tasks_list:
                for reduce_tasks, duration in timings[map_tasks]:
                    if duration is not None:
                        f.write(f"{map_tasks},{reduce_tasks},{duration}\n")
        print(f"Scaling data saved as: {csv_filepath}")
        
        plt.show()
        plt.close()
    else:
        print("No successful results to plot.")

if __name__ == '__main__':
    parser = argparse.ArgumentParser(description="MapReduce Resource Scaling Benchmark Tool.")
    parser.add_argument('--profile', type=str, required=True, choices=['combined', 'separated'],
                        help='Which Docker Compose profile is running: "combined" or "separated"')
    parser.add_argument('--fixed_size', type=int, default=20,
                        help='Fixed input file size in MB (default: 20)')
    parser.add_argument('--map_tasks', type=str, default="1,2,4,6",
                        help='Comma-separated list of map tasks to test (e.g., 1,2,4,6)')
    parser.add_argument('--reduce_tasks', type=str, default="1,2",
                        help='Comma-separated list of reduce tasks to test (e.g., 1,2)')

    args = parser.parse_args()

    try:
        import matplotlib.pyplot as plt
        import numpy as np
    except ImportError:
        print("\nWARNING: matplotlib or numpy not found. Timings will be printed, but no plot generated.")
        print("Install them with: pip install matplotlib numpy")
        sys.exit(1)

    # Parse map and reduce tasks
    try:
        map_tasks_list = [int(x.strip()) for x in args.map_tasks.split(',')]
        reduce_tasks_list = [int(x.strip()) for x in args.reduce_tasks.split(',')]
    except ValueError:
        print("Error: The --map_tasks and --reduce_tasks arguments must be comma-separated lists of integers.")
        sys.exit(1)

    # Generate all combinations of map and reduce tasks
    TEST_CONFIGS = [(m, r) for m in map_tasks_list for r in reduce_tasks_list]
    
    LOCAL_INPUT_FILE = "scaling_input.txt"
    HDFS_INPUT_PATH = "/user/scaling_test/fixed_input.txt"

    print("\n" + "="*70)
    print("STARTING MAPREDUCE RESOURCE SCALING BENCHMARK")
    print(f"NOTE: Ensure Docker Compose is running with: docker compose --profile {args.profile} up -d")
    print(f"Profile: {args.profile}")
    print(f"Fixed Input Size: {args.fixed_size} MB")
    print(f"Map Tasks to test: {map_tasks_list}")
    print(f"Reduce Tasks to test: {reduce_tasks_list}")
    print(f"Total configurations: {len(TEST_CONFIGS)}")
    print("="*70)
    
    # 1. Generate and upload the fixed data set once
    try:
        generate_and_upload_fixed_data(LOCAL_INPUT_FILE, args.fixed_size, HDFS_INPUT_PATH)
    except RuntimeError as e:
        print(f"FATAL: Failed to set up initial data. Check Docker status. Error: {e}")
        sys.exit(1)

    # 2. Run the actual scaling tests
    all_timings = run_scaling_test(TEST_CONFIGS, HDFS_INPUT_PATH, args.profile)

    # 3. Plot results
    plot_results(all_timings, args.fixed_size, args.profile)

    # 4. Cleanup local file
    if os.path.exists(LOCAL_INPUT_FILE):
        os.remove(LOCAL_INPUT_FILE)
        
    print("\nBENCHMARK COMPLETE.")