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
LOCAL_TEST_FILE = "replication_test_input.txt" # Fixed input file name
HDFS_INPUT_FILE = "/user/replication_test/input.txt" # Fixed HDFS input path

# --- Utility Functions ---

def run_command(cmd, check_output=False):
    """Helper to run shell commands."""
    print(f"Executing: {' '.join(cmd)}")
    try:
        if check_output:
            # Capture output if needed, though often complex for Hadoop logs
            return subprocess.check_output(cmd, stderr=subprocess.STDOUT, text=True).strip()
        else:
            # Setting capture_output=False so the Hadoop/YARN logs print directly
            subprocess.run(cmd, check=True, text=True) 
    except subprocess.CalledProcessError as e:
        print(f"Streaming Command Failed! Error executing command: {e}")
        raise RuntimeError(f"Command failed: {' '.join(cmd)}") from e
    except FileNotFoundError:
        print(f"Error: Command '{cmd[0]}' not found. Is Docker/Docker Compose installed?")
        sys.exit(1)

def set_replication_factor(hdfs_path, factor):
    """Sets the HDFS replication factor for a file/directory."""
    print(f"Setting replication factor for '{hdfs_path}' to {factor}...")
    try:
        # -R flag applies it recursively, which is safe for files
        run_command(["docker", "compose", "exec", HDFS_NAMENODE_HOST, 
                     "hdfs", "dfs", "-setrep", "-R", str(factor), hdfs_path])
        print(f"Replication factor successfully set to {factor}.")
    except Exception as e:
        print(f"Failed to set replication factor: {e}")
        raise

def upload_file(source_path, dest_path):
    """Uploads a file from local filesystem to HDFS via the namenode container."""
    print(f"Uploading file from local: '{source_path}' to HDFS: '{dest_path}'")
    try:
        dest_dir = os.path.dirname(dest_path)
        if dest_dir and dest_dir != "/":
            run_command(["docker", "compose", "exec", HDFS_NAMENODE_HOST, "hdfs", "dfs", "-mkdir", "-p", dest_dir])

        # Use a consistent temp file name in the container
        run_command(["docker", "compose", "cp", source_path, f"{HDFS_NAMENODE_HOST}:/tmp/input_file_repl_test"])
        # Use -f to overwrite if it exists
        run_command(["docker", "compose", "exec", HDFS_NAMENODE_HOST, "hdfs", "dfs", "-put", "-f", "/tmp/input_file_repl_test", dest_path])
        run_command(["docker", "compose", "exec", HDFS_NAMENODE_HOST, "rm", "/tmp/input_file_repl_test"])
        print("File uploaded successfully to HDFS.")
    except Exception as e:
        print(f"Upload failed: {e}")
        raise

def submit_job(input_path, output_path, map_tasks, reduce_tasks):
    """Submits a MapReduce job and returns its execution time."""
    start_time = time.time()
    
    # 1. Clean up previous output directory
    check_cmd = ["docker", "compose", "exec", HDFS_NAMENODE_HOST, "hdfs", "dfs", "-test", "-d", output_path]
    result = subprocess.run(check_cmd, capture_output=True)
    if result.returncode == 0: 
        run_command(["docker", "compose", "exec", HDFS_NAMENODE_HOST, "hdfs", "dfs", "-rm", "-r", "-skipTrash", output_path])

    # 2. Copy scripts to namenode container for Distributed Cache
    # NOTE: Assuming scripts are copied only once or are persistent for this test.
    # For a robust test, they should be copied every time or checked for existence.
    try:
        run_command(["docker", "compose", "cp", DEFAULT_MAPPER, f"{HDFS_NAMENODE_HOST}:/tmp/{DEFAULT_MAPPER}"])
        run_command(["docker", "compose", "cp", DEFAULT_REDUCER, f"{HDFS_NAMENODE_HOST}:/tmp/{DEFAULT_REDUCER}"])
        run_command(["docker", "compose", "cp", DEFAULT_PROTOBUF, f"{HDFS_NAMENODE_HOST}:/tmp/{DEFAULT_PROTOBUF}"])
    except:
        # Use existing files if cp fails (e.g., in a non-compose environment)
        print("Warning: Could not copy mapper/reducer/protobuf. Relying on existing files in container /tmp.")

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
    
    if os.path.exists(filename):
        print(f"Using existing local file '{filename}'. Size: {os.path.getsize(filename) / (1024*1024):.2f} MB")
        return os.path.getsize(filename) / (1024*1024)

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

def run_replication_test(replication_factors, file_size_mb, map_tasks, reduce_tasks, architecture_name):
    """
    Main test driver to run the MapReduce job across various HDFS replication factors.
    """
    timings = []
    
    # 1. Generate and upload the *single* input file once
    print("\n" + "#"*70)
    print(f"STEP 1: Generating and Uploading Fixed Input File ({file_size_mb} MB)")
    print("#"*70)
    
    try:
        # Generate local data (or use existing)
        actual_size = generate_local_data(LOCAL_TEST_FILE, file_size_mb)
        
        # Upload data to HDFS (it will be overwritten on subsequent tests if already there)
        upload_file(LOCAL_TEST_FILE, HDFS_INPUT_FILE)
        
    except Exception as e:
        print(f"Initial setup (data generation/upload) failed: {e}")
        return []

    # 2. Iterate and test for each replication factor
    for i, repl_factor in enumerate(replication_factors):
        print("\n" + "="*50)
        print(f"--- Running Test {i+1}/{len(replication_factors)}: Replication Factor R={repl_factor} ---")
        print("="*50)

        try:
            hdfs_output_path = f"/user/replication_test/output_r{repl_factor}"

            # A. Set the replication factor for the HDFS input file
            set_replication_factor(HDFS_INPUT_FILE, repl_factor)
            
            # B. Submit and measure job
            duration = submit_job(
                input_path=HDFS_INPUT_FILE, 
                output_path=hdfs_output_path, 
                map_tasks=map_tasks, 
                reduce_tasks=reduce_tasks
            )
            
            timings.append((repl_factor, duration))

        except RuntimeError as e:
            print(f"Test failed for Replication Factor R={repl_factor}. Skipping. Error: {e}")
            timings.append((repl_factor, None))
            continue
            
    # Final local cleanup (optional, based on preference)
    # if os.path.exists(LOCAL_TEST_FILE):
    #     os.remove(LOCAL_TEST_FILE)

    return actual_size, timings

# --- Plotting and Analysis ---

def plot_results(file_size_mb, results, map_tasks, reduce_tasks, architecture_name):
    """Plots performance results based on replication factor."""
    if not results:
        print("No results to plot.")
        return

    # Filter out failed runs
    successful_results = [(repl_factor, duration) for repl_factor, duration in results if duration is not None]
    
    if not successful_results:
        print("No successful results to plot.")
        return

    # Extract data for plotting
    factors = [r[0] for r in successful_results]
    times = [r[1] for r in successful_results]
    
    print(f"\n--- {architecture_name} Replication Test Results (Input Size: {file_size_mb:.2f} MB) ---")
    for factor, duration in successful_results:
        print(f"Replication Factor (R): {factor} | Time: {duration:.2f} s")

    # Create plots directory
    plots_dir = "replication_plots"
    os.makedirs(plots_dir, exist_ok=True)

    # Generate filenames
    plot_filename = f"replication_performance_{architecture_name}_M{map_tasks}_R{reduce_tasks}.png"
    csv_filename = f"replication_data_{architecture_name}_M{map_tasks}_R{reduce_tasks}.csv"
    
    plot_filepath = os.path.join(plots_dir, plot_filename)
    csv_filepath = os.path.join(plots_dir, csv_filename)

    # Create plot
    plt.figure(figsize=(10, 6))
    plt.plot(factors, times, marker='o', linestyle='-', color='red', 
             linewidth=2, markersize=8)
    plt.title(f'MapReduce Time vs. HDFS Replication Factor ({architecture_name})\nInput: {file_size_mb:.2f}MB, Tasks: M={map_tasks}, R={reduce_tasks}', fontsize=14)
    plt.xlabel('HDFS Replication Factor (R)', fontsize=12)
    plt.ylabel('Execution Time (Seconds)', fontsize=12)
    plt.grid(True, linestyle='--', alpha=0.6)
    plt.xticks(factors) # Ensure x-axis ticks are the tested factors
    
    # Dynamic y-axis scaling with padding
    if times:
        max_time = max(times)
        plt.ylim(0, max_time * 1.1)
    
    plt.tight_layout()
    
    # Save the plot
    plt.savefig(plot_filepath, dpi=300, bbox_inches='tight')
    print(f"Plot saved as: {plot_filepath}")
    
    # Save CSV data
    with open(csv_filepath, 'w') as f:
        f.write("replication_factor,execution_time_seconds\n")
        for factor, duration in successful_results:
            f.write(f"{factor},{duration}\n")
    print(f"Data saved as: {csv_filepath}")
    
    plt.close()

# --- Main Execution ---

if __name__ == '__main__':
    parser = argparse.ArgumentParser(description="HDFS Replication Factor Performance Testing Tool.")
    parser.add_argument('--map_tasks', type=int, default=2, help='Fixed number of map tasks for the test.')
    parser.add_argument('--reduce_tasks', type=int, default=1, help='Fixed number of reduce tasks for the test.')
    parser.add_argument('--factors', type=str, default="1,2,3", 
                        help='Comma-separated list of HDFS replication factors to test (e.g., 1,2,3).')
    parser.add_argument('--file_size_mb', type=float, default=10.0, 
                        help='Fixed size of the input file in MB.')
    parser.add_argument('--profile', type=str, choices=['combined', 'separated'], required=True,
                        help='Which architecture to test: "combined" or "separated"')

    args = parser.parse_args()

    # Convert the comma-separated string to a list of integers
    try:
        replication_factors = [int(s.strip()) for s in args.factors.split(',')]
    except ValueError:
        print("Error: The --factors argument must be a comma-separated list of integers.")
        sys.exit(1)

    print("\n" + "="*70)
    print("HDFS REPLICATION FACTOR PERFORMANCE TESTING")
    print(f"Test Parameters: Input Size={args.file_size_mb} MB, Map Tasks={args.map_tasks}, Reduce Tasks={args.reduce_tasks}")
    print(f"Replication Factors to Test (R): {replication_factors}")
    print(f"Architecture: {args.profile}")
    print("NOTE: Ensure Docker Compose is running with the correct architecture before starting!")
    print("NOTE: Ensure 'mapper.py', 'reducer.py', and 'mr_messages_pb2.py' are in the current directory.")
    print("="*70)

    # Run performance tests
    actual_size, results = run_replication_test(replication_factors, args.file_size_mb, args.map_tasks, args.reduce_tasks, args.profile)

    # Plot results
    plot_results(actual_size, results, args.map_tasks, args.reduce_tasks, args.profile)

    print("\nBENCHMARK COMPLETE.")