import argparse
import sys
import subprocess
import os
import time
import numpy as np
import matplotlib.pyplot as plt

# --- Configuration Constants ---
HDFS_NAMENODE_HOST = "nn" 
HADOOP_STREAMING_JAR_PATH = "/hadoop-3.3.6/share/hadoop/tools/lib/hadoop-streaming-3.3.6.jar"
DEFAULT_MAPPER = "mapper.py"
DEFAULT_REDUCER = "reducer.py"
DEFAULT_PROTOBUF = "mr_messages_pb2.py"

# --- Utility Functions ---

def run_command(cmd, check_output=False):
    """Helper to run shell commands."""
    print(f"Executing: {' '.join(cmd)}")
    try:
        if check_output:
            return subprocess.check_output(cmd, stderr=subprocess.STDOUT, text=True).strip()
        else:
            subprocess.run(cmd, check=True, text=True) 
    except subprocess.CalledProcessError as e:
        print(f"Streaming Command Failed! Error executing command: {e}")
        raise RuntimeError(f"Command failed: {' '.join(cmd)}") from e
    except FileNotFoundError:
        print(f"Error: Command '{cmd[0]}' not found. Is Docker/Docker Compose installed?")
        sys.exit(1)

def upload_file(source_path, dest_path):
    """Uploads a file from local filesystem to HDFS via the namenode container."""
    print(f"Uploading file from local: '{source_path}' to HDFS: '{dest_path}'")
    try:
        dest_dir = os.path.dirname(dest_path)
        if dest_dir and dest_dir != "/":
            run_command(["docker", "compose", "exec", HDFS_NAMENODE_HOST, "hdfs", "dfs", "-mkdir", "-p", dest_dir])

        run_command(["docker", "compose", "cp", source_path, f"{HDFS_NAMENODE_HOST}:/tmp/input_file_test"])
        run_command(["docker", "compose", "exec", HDFS_NAMENODE_HOST, "hdfs", "dfs", "-put", "-f", "/tmp/input_file_test", dest_path])
        run_command(["docker", "compose", "exec", HDFS_NAMENODE_HOST, "rm", "/tmp/input_file_test"])
        print("File uploaded successfully to HDFS.")
    except Exception as e:
        print(f"Upload failed: {e}")
        raise

def submit_job(input_path, output_path, map_tasks, reduce_tasks, map_script, reduce_script, protobuf_script):
    """Submits a MapReduce job and returns its execution time."""
    start_time = time.time()
    
    # 1. Clean up previous output directory
    check_cmd = ["docker", "compose", "exec", HDFS_NAMENODE_HOST, "hdfs", "dfs", "-test", "-d", output_path]
    result = subprocess.run(check_cmd, capture_output=True)
    if result.returncode == 0: 
        run_command(["docker", "compose", "exec", HDFS_NAMENODE_HOST, "hdfs", "dfs", "-rm", "-r", "-skipTrash", output_path])

    # 2. Copy scripts to namenode container for Distributed Cache
    run_command(["docker", "compose", "cp", map_script, f"{HDFS_NAMENODE_HOST}:/tmp/{DEFAULT_MAPPER}"])
    run_command(["docker", "compose", "cp", reduce_script, f"{HDFS_NAMENODE_HOST}:/tmp/{DEFAULT_REDUCER}"])
    run_command(["docker", "compose", "cp", protobuf_script, f"{HDFS_NAMENODE_HOST}:/tmp/{DEFAULT_PROTOBUF}"])

    # 3. Build the Hadoop streaming command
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

    # 4. Execute the Hadoop streaming command
    hadoop_streaming_full_cmd_str = " ".join(hadoop_streaming_cmd)
    full_exec_cmd = ["docker", "compose", "exec", HDFS_NAMENODE_HOST, "bash", "-c", hadoop_streaming_full_cmd_str]
    run_command(full_exec_cmd) 

    end_time = time.time()
    duration = end_time - start_time
    
    print(f"Job completed in {duration:.2f} seconds.")
    return duration

# --- Test Data Generator ---

def generate_local_data(filename, size_mb):
    """Generates a local dummy text file of specified size."""
    words_per_mb = 1024 * 1024 / 10 
    total_words = int(words_per_mb * size_mb)
    
    print(f"Generating local file '{filename}' with approx. {size_mb}MB ({total_words} words)...")

    MOCK_DICTIONARY = ["apple", "banana", "cherry", "date", "elderberry", "fig", "grape", "kiwi", "lemon", "mango"]
    words_per_line = 100 
    
    with open(filename, 'w') as f:
        words_written = 0
        while words_written < total_words:
            line_words = [MOCK_DICTIONARY[np.random.randint(0, len(MOCK_DICTIONARY))] 
                          for _ in range(min(words_per_line, total_words - words_written))]
            f.write(" ".join(line_words) + "\n")
            words_written += len(line_words)

    actual_size_bytes = os.path.getsize(filename)
    print(f"Local file generation complete. Actual size: {actual_size_bytes / (1024*1024):.2f} MB")
    return actual_size_bytes / (1024*1024)

# --- Performance Runner ---

def run_performance_test(test_sizes_mb, map_tasks, reduce_tasks, architecture_name):
    """
    Main test driver to run the MapReduce job across various input sizes.
    """
    timings = []
    
    # Clean up old local test file if it exists
    local_test_file = "test_input.txt"
    if os.path.exists(local_test_file):
        os.remove(local_test_file)

    for i, size_mb in enumerate(test_sizes_mb):
        print("\n" + "="*50)
        print(f"--- Running Test {i+1}/{len(test_sizes_mb)}: {size_mb} MB Input ({architecture_name}) ---")
        print("="*50)

        try:
            # 1. Generate local data
            actual_size = generate_local_data(local_test_file, size_mb)
            
            # 2. Upload data to HDFS
            hdfs_input_path = f"/user/test/input_{i}.txt"
            hdfs_output_path = f"/user/test/output_{i}"
            upload_file(local_test_file, hdfs_input_path)
            
            # 3. Submit and measure job
            duration = submit_job(
                input_path=hdfs_input_path, 
                output_path=hdfs_output_path, 
                map_tasks=map_tasks, 
                reduce_tasks=reduce_tasks, 
                map_script=DEFAULT_MAPPER,
                reduce_script=DEFAULT_REDUCER,
                protobuf_script=DEFAULT_PROTOBUF
            )
            
            timings.append((actual_size, duration))

        except RuntimeError as e:
            print(f"Test failed for size {size_mb} MB. Skipping. Error: {e}")
            timings.append((size_mb, None))
            continue
        except Exception as e:
            print(f"An unexpected error occurred: {e}")
            break
            
    # Final local cleanup
    if os.path.exists(local_test_file):
        os.remove(local_test_file)

    return timings

# --- Plotting and Analysis ---

def plot_results(results, map_tasks, reduce_tasks, test_sizes_mb, architecture_name):
    """Plots performance results for a single architecture."""
    if not results:
        print("No results to plot.")
        return

    # Filter out failed runs
    successful_results = [(size, duration) for size, duration in results if duration is not None]
    
    if not successful_results:
        print("No successful results to plot.")
        return

    # Extract data for plotting
    sizes = [r[0] for r in successful_results]
    times = [r[1] for r in successful_results]
    
    print(f"\n--- {architecture_name} Architecture Results ---")
    for size, duration in successful_results:
        print(f"Input Size: {size:.2f} MB | Time: {duration:.2f} s")

    # Create plots directory
    plots_dir = "performance_plots"
    os.makedirs(plots_dir, exist_ok=True)

    # Generate filenames
    plot_filename = f"performance_{architecture_name}_M{map_tasks}_R{reduce_tasks}.png"
    csv_filename = f"performance_data_{architecture_name}_M{map_tasks}_R{reduce_tasks}.csv"
    
    plot_filepath = os.path.join(plots_dir, plot_filename)
    csv_filepath = os.path.join(plots_dir, csv_filename)

    # Create plot
    plt.figure(figsize=(10, 6))
    plt.plot(sizes, times, marker='o', linestyle='-', color='blue', 
             linewidth=2, markersize=8)
    plt.title(f'MapReduce Performance - {architecture_name} (Time vs. Input Size)\nTasks: M={map_tasks}, R={reduce_tasks}', fontsize=14)
    plt.xlabel('Input Data Size (MB)', fontsize=12)
    plt.ylabel('Execution Time (Seconds)', fontsize=12)
    plt.grid(True, linestyle='--', alpha=0.6)
    plt.xticks(test_sizes_mb)
    
    # Dynamic y-axis scaling with padding
    if times:
        max_time = max(times)
        plt.ylim(0, max_time * 1.1)  # Add 10% padding at the top
    
    plt.tight_layout()
    
    # Save the plot
    plt.savefig(plot_filepath, dpi=300, bbox_inches='tight')
    print(f"Plot saved as: {plot_filepath}")
    
    # Save CSV data
    with open(csv_filepath, 'w') as f:
        f.write("input_size_mb,execution_time_seconds\n")
        for size, duration in successful_results:
            f.write(f"{size},{duration}\n")
    print(f"Data saved as: {csv_filepath}")
    
    plt.close()

# --- Main Execution ---

if __name__ == '__main__':
    parser = argparse.ArgumentParser(description="MapReduce Performance Testing Tool.")
    parser.add_argument('--map_tasks', type=int, default=2, help='Fixed number of map tasks for the test.')
    parser.add_argument('--reduce_tasks', type=int, default=1, help='Fixed number of reduce tasks for the test.')
    parser.add_argument('--sizes', type=str, default="1,5,10", 
                        help='Comma-separated list of input file sizes in MB to test (e.g., 1,5,10,20).')
    parser.add_argument('--architecture', type=str, choices=['combined', 'separated'], required=True,
                        help='Which architecture to test: "combined" or "separated"')

    args = parser.parse_args()

    # Convert the comma-separated string to a list of floats
    try:
        test_sizes_mb = [float(s.strip()) for s in args.sizes.split(',')]
    except ValueError:
        print("Error: The --sizes argument must be a comma-separated list of numbers (MB).")
        sys.exit(1)

    print("\n" + "="*70)
    print("MAPREDUCE PERFORMANCE TESTING")
    print(f"Test Parameters: Map Tasks={args.map_tasks}, Reduce Tasks={args.reduce_tasks}")
    print(f"Input Sizes to Test (MB): {test_sizes_mb}")
    print(f"Architecture: {args.architecture}")
    print("NOTE: Ensure Docker Compose is running with the correct architecture before starting!")
    print("NOTE: Ensure 'mapper.py', 'reducer.py', and 'mr_messages_pb2.py' are in the current directory.")
    print("="*70)

    # Run performance tests
    results = run_performance_test(test_sizes_mb, args.map_tasks, args.reduce_tasks, args.architecture)

    # Plot results
    plot_results(results, args.map_tasks, args.reduce_tasks, test_sizes_mb, args.architecture)

    print("\nBENCHMARK COMPLETE.")