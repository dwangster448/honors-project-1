import subprocess
import os
import time
import re
import random
import string
import matplotlib.pyplot as plt
import numpy as np

# --- Configuration ---
HDFS_NAMENODE_CONTAINER = "h1-nn-1" # Name of the HDFS NameNode container
HDFS_NAMENODE_HOST = "nn"          # Hostname within the Docker network (used for hdfs:// URLs)
HDFS_PORT = 9000                   # HDFS NameNode RPC port

CLIENT_SCRIPT = "client.py"        # Path to the client.py script
MR_SCRIPT = "mr.py"                # Path to the MapReduce script (containing mapper/reducer functions)

LOCAL_INPUT_FILENAME_PREFIX = "perf_input_" # Prefix for temporary local input files
NAMENODE_INPUT_PATH_PREFIX = "/perf_input_" # Prefix for temporary input files in namenode before copied to HDFS
HDFS_INPUT_PATH_PREFIX = "/perf_input_"     # Prefix for input files in HDFS
HDFS_OUTPUT_DIR_PREFIX = "/perf_output_"    # Prefix for MapReduce output directories in HDFS

MAP_TASKS = 4
REDUCE_TASKS = 2

# Word count sizes for performance testing
WORD_COUNT_SIZES = [1000, 10000, 50000, 100000, 200000] # Example sizes, adjust as needed

# --- Helper Functions ---
def run_command(cmd, check_output=False, suppress_error_output=False):
    """Executes a shell command."""
    print(f"Running command: {' '.join(cmd)}")
    try:
        if check_output:
            result = subprocess.run(cmd, capture_output=True, text=True, check=True)
            return result.stdout.strip()
        else:
            subprocess.run(cmd, check=True, capture_output=True if suppress_error_output else False)
    except subprocess.CalledProcessError as e:
        print(f"Command failed with exit code {e.returncode}: {' '.join(cmd)}")
        if not suppress_error_output:
            if e.stdout:
                print(f"Stdout:\n{e.stdout}")
            if e.stderr:
                print(f"Stderr:\n{e.stderr}")
        raise
    except FileNotFoundError:
        print(f"Error: Command '{cmd[0]}' not found. Make sure it's in your PATH.")
        raise

def generate_random_words_file(filename, num_words):
    """Generates a file with random words."""
    print(f"Generating local input file: {filename} with {num_words} words...")
    words = []
    # Using a fixed set of common words to ensure some repetition for Word Count
    common_words = ["hello", "world", "python", "mapreduce", "data", "test", "example", "word", "count", "big"]
    
    for _ in range(num_words):
        # Pick a random word from common_words or generate a new random string
        if random.random() < 0.8: # 80% chance to use common words for better test data
            word = random.choice(common_words)
        else: # 20% chance to generate a random word
            word_len = random.randint(3, 10)
            word = ''.join(random.choices(string.ascii_lowercase, k=word_len))
        words.append(word)

    with open(filename, "w") as f:
        f.write(" ".join(words))
    print(f"Created local input file: {filename}")

def prepare_and_upload_data(local_filename, namenode_path, hdfs_path):
    """
    Copies a local file to the NameNode container and then into HDFS.
    """
    print(f"\n--- Preparing and uploading data for {local_filename} ---")
    
    # 1. Copy local file to NameNode container
    run_command(["docker", "cp", local_filename, f"{HDFS_NAMENODE_CONTAINER}:{namenode_path}"])
    print(f"Copied {local_filename} to {HDFS_NAMENODE_CONTAINER}:{namenode_path}")

    # Wait after copying the file to the container's local filesystem
    print("Waiting 10 seconds after copying to NameNode container...")
    time.sleep(10)

    # 2. Copy file from NameNode local FS to HDFS
    # As per request, keeping `hdfs dfs -rm` commented out and relying on `cp -f` for overwrite.
    # Note: standard HDFS `cp` does not have a `-f` flag for force overwrite.
    # If a file already exists, `hdfs dfs -cp` will typically fail unless the destination is a directory.
    # For robust overwriting of files from local FS to HDFS, `hdfs dfs -put -f` is generally recommended.
    # run_command(["docker", "exec", "-it", HDFS_NAMENODE_CONTAINER, "hdfs", "dfs", "-rm", "-f", f"hdfs://{HDFS_NAMENODE_HOST}:{HDFS_PORT}{hdfs_path}"], suppress_error_output=True)
    
    # We retain a sleep before the HDFS copy operation.
    print("Waiting 10 seconds before copying file into HDFS...")
    time.sleep(10)
    
    # Using 'hdfs dfs -cp -f' as requested.
    run_command(["docker", "exec", "-it", HDFS_NAMENODE_CONTAINER, "hdfs", "dfs", "-cp", "-f", namenode_path, f"hdfs://{HDFS_NAMENODE_HOST}:{HDFS_PORT}{hdfs_path}"])
    print(f"Copied {namenode_path} from NameNode local FS to HDFS using cp -f, attempting to overwrite if it existed.")

def submit_mapreduce_job_and_measure(hdfs_input_path, hdfs_output_dir):
    """
    Submits the MapReduce job using client.py and measures execution time.
    """
    print(f"\n--- Submitting MapReduce job for input: {hdfs_input_path} ---")
    cmd = [
        "python3", CLIENT_SCRIPT, "submit",
        f"--mr_location={MR_SCRIPT}",
        f"--source={hdfs_input_path}",
        f"--output={hdfs_output_dir}",
        f"--map={MAP_TASKS}",
        f"--reduce={REDUCE_TASKS}"
    ]
    
    start_time = time.time()
    output_raw = run_command(cmd, check_output=True)
    end_time = time.time()
    
    execution_time = end_time - start_time
    print(f"MapReduce job completed in {execution_time:.2f} seconds.")
    print(f"Client raw output:\n{output_raw}")

    # Basic check for success
    if "state: \"SUCCESS\"" not in output_raw:
        print("Error: MapReduce job did not report SUCCESS.")
        if "state: \"FAILURE\"" in output_raw:
            print("MapReduce job submission reported FAILURE by the boss.")
        raise ValueError("MapReduce job failed.")
        
    return execution_time

def cleanup_data(local_filename, namenode_path, hdfs_path, hdfs_output_dir):
    """Cleans up local, NameNode container, and HDFS test files/directories."""
    print(f"\n--- Cleaning up data for {local_filename} ---")
    
    # Remove local input file
    if os.path.exists(local_filename):
        os.remove(local_filename)
        print(f"Removed local file: {local_filename}")

    # Remove NameNode container local file (if it exists)
    # This might fail if the container restarted or if the file was already cleaned, hence suppress_error_output
    run_command(["docker", "exec", "-it", HDFS_NAMENODE_CONTAINER, "rm", "-f", namenode_path], suppress_error_output=True)
    print(f"Attempted to remove NameNode container local file: {namenode_path}")

    # Remove HDFS input file and output directory
    run_command(["docker", "exec", "-it", HDFS_NAMENODE_CONTAINER, "hdfs", "dfs", "-rm", "-f", "-skipTrash", hdfs_path], suppress_error_output=True)
    print(f"Attempted to remove HDFS input file: {hdfs_path}")

    run_command(["docker", "exec", "-it", HDFS_NAMENODE_CONTAINER, "hdfs", "dfs", "-rm", "-r", "-f", "-skipTrash", hdfs_output_dir], suppress_error_output=True)
    print(f"Attempted to remove HDFS output directory: {hdfs_output_dir}")

def plot_results(word_counts, execution_times):
    """Plots the performance results."""
    print("\n--- Plotting results ---")
    
    plt.figure(figsize=(10, 6))
    plt.plot(word_counts, execution_times, marker='o', linestyle='-', color='blue')
    plt.title('MapReduce Performance vs. Input Word Count')
    plt.xlabel('Number of Words in Input')
    plt.ylabel('Execution Time (seconds)')
    plt.grid(True)
    plt.xscale('log') # Use log scale for x-axis if word counts vary widely
    plt.xticks(word_counts, labels=[f"{c:,}" for c in word_counts], rotation=45, ha='right')
    plt.tight_layout()
    
    plot_filename = "performance_words.png"
    plt.savefig(plot_filename)
    print(f"Performance plot saved to {plot_filename}")
    plt.show()

def run_warmup_job():
    """Runs a small MapReduce job to warm up the system."""
    print("\n--- Running warm-up MapReduce job ---")
    warmup_num_words = 100 # A very small input
    local_input_file = f"{LOCAL_INPUT_FILENAME_PREFIX}warmup.txt"
    namenode_input_path = f"{NAMENODE_INPUT_PATH_PREFIX}warmup.txt"
    hdfs_input_path = f"{HDFS_INPUT_PATH_PREFIX}warmup.txt"
    hdfs_output_dir = f"{HDFS_OUTPUT_DIR_PREFIX}warmup/"

    try:
        generate_random_words_file(local_input_file, warmup_num_words)
        prepare_and_upload_data(local_input_file, namenode_input_path, hdfs_input_path)
        
        # Suppress output for warm-up job for cleaner logs
        print("Submitting warm-up job (output suppressed)...")
        cmd = [
            "python3", CLIENT_SCRIPT, "submit",
            f"--mr_location={MR_SCRIPT}",
            f"--source={hdfs_input_path}",
            f"--output={hdfs_output_dir}",
            f"--map={MAP_TASKS}",
            f"--reduce={REDUCE_TASKS}"
        ]
        # Using a more robust subprocess call for warm-up to ensure it doesn't block
        subprocess.run(cmd, capture_output=True, text=True, check=True)
        print("Warm-up job completed.")
    except Exception as e:
        print(f"Warning: Warm-up job failed: {e}. Performance results might be affected by cold start.")
    finally:
        cleanup_data(local_input_file, namenode_input_path, hdfs_input_path, hdfs_output_dir)
        print("Warm-up data cleaned up.")

def main():
    exit_code = 1 # Assume failure by default
    performance_results = [] # Store (word_count, execution_time) tuples

    print("\n--- Starting MapReduce Performance Test (by word count) ---")
    
    try:
        print("Bringing down existing Docker services (if any)...")
        run_command(["docker", "compose", "down"], suppress_error_output=True) 
        
        print("Bringing up Docker services...")
        run_command(["docker", "compose", "up", "-d"])

        print("Waiting 15 seconds for Docker services to stabilize after startup...")
        time.sleep(15)

        run_warmup_job()
        print("\n--- Starting actual performance measurements ---")

        for num_words in WORD_COUNT_SIZES:
            local_input_file = f"{LOCAL_INPUT_FILENAME_PREFIX}{num_words}.txt"
            namenode_input_path = f"{NAMENODE_INPUT_PATH_PREFIX}{num_words}.txt"
            hdfs_input_path = f"{HDFS_INPUT_PATH_PREFIX}{num_words}.txt"
            hdfs_output_dir = f"{HDFS_OUTPUT_DIR_PREFIX}{num_words}/" # Each test gets its own output dir

            try:
                generate_random_words_file(local_input_file, num_words)
                prepare_and_upload_data(local_input_file, namenode_input_path, hdfs_input_path)
                
                execution_time = submit_mapreduce_job_and_measure(hdfs_input_path, hdfs_output_dir)
                performance_results.append((num_words, execution_time))
                
            except Exception as e:
                print(f"Error during test for {num_words} words: {e}")
                exit_code = 1
                break # Stop further tests if one fails
            finally:
                # Cleanup for each specific run
                cleanup_data(local_input_file, namenode_input_path, hdfs_input_path, hdfs_output_dir)

        if performance_results:
            word_counts = [res[0] for res in performance_results]
            execution_times = [res[1] for res in performance_results]
            plot_results(word_counts, execution_times)
            print("\n--- All performance tests completed ---")
            exit_code = 0 # Mark as success if at least some results were gathered
        else:
            print("\n--- No performance results gathered ---")

    except Exception as e:
        print(f"\nAn unhandled error occurred during the overall test setup/teardown: {e}")
        exit_code = 1
    finally:
        # Final cleanup for docker-compose down, regardless of test results
        print("")
        # print("\n--- Final cleanup: Bringing down Docker services ---")
        # run_command(["docker", "compose", "down"], suppress_error_output=True) 
    
    return exit_code

if __name__ == "__main__":
    exit(main())
