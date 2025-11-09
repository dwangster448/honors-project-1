import sys
import subprocess
import os
import json
from collections import Counter

# --- Configuration Constants (Same as client.py) ---
HDFS_NAMENODE_HOST = "nn" 
HADOOP_STREAMING_JAR_PATH = "/hadoop-3.3.6/share/hadoop/tools/lib/hadoop-streaming-3.3.6.jar"
DEFAULT_MAPPER = "mapper.py"
DEFAULT_REDUCER = "reducer.py"
DEFAULT_PROTOBUF = "mr_messages_pb2.py"

# --- Known Test Data ---
TEST_INPUT_DATA = [
    "hello world",
    "world is beautiful",
    "hello again",
    "again again"
]

# The expected output for the simple word count job
# The format is a dictionary where key is the word and value is its count.
EXPECTED_OUTPUT = {
    "hello": 2,
    "world": 2,
    "is": 1,
    "beautiful": 1,
    "again": 3
}

# --- Utility Functions (Adapted from performance_tester.py) ---

def run_command(cmd):
    """Helper to run shell commands and check for errors."""
    print(f"Executing: {' '.join(cmd)}")
    try:
        subprocess.run(cmd, check=True, text=True, stdout=sys.stdout, stderr=sys.stderr)
    except subprocess.CalledProcessError as e:
        raise RuntimeError(f"Command failed: {' '.join(cmd)}") from e

def setup_test_files(input_path, output_path, local_input_file):
    """Generates local input file, uploads it, and cleans up old HDFS output."""
    print("Setting up test files...")
    
    # 1. Create local input file
    with open(local_input_file, 'w') as f:
        for line in TEST_INPUT_DATA:
            f.write(line + "\n")

    # 2. Upload file
    try:
        dest_dir = os.path.dirname(input_path)
        if dest_dir and dest_dir != "/":
            run_command(["docker", "compose", "exec", HDFS_NAMENODE_HOST, "hdfs", "dfs", "-mkdir", "-p", dest_dir])

        run_command(["docker", "compose", "cp", local_input_file, f"{HDFS_NAMENODE_HOST}:/tmp/input_file_test_correctness"])
        run_command(["docker", "compose", "exec", HDFS_NAMENODE_HOST, "hdfs", "dfs", "-put", "-f", "/tmp/input_file_test_correctness", input_path])
        run_command(["docker", "compose", "exec", HDFS_NAMENODE_HOST, "rm", "/tmp/input_file_test_correctness"])

    except Exception as e:
        raise RuntimeError(f"File setup failed: {e}")

    # 3. Clean up previous output directory
    check_cmd = ["docker", "compose", "exec", HDFS_NAMENODE_HOST, "hdfs", "dfs", "-test", "-d", output_path]
    result = subprocess.run(check_cmd, capture_output=True)
    if result.returncode == 0: 
        run_command(["docker", "compose", "exec", HDFS_NAMENODE_HOST, "hdfs", "dfs", "-rm", "-r", "-skipTrash", output_path])

    print("Setup complete.")

def submit_and_run_job(input_path, output_path):
    """Submits the MapReduce job."""
    print("Submitting MapReduce job...")
    
    # Copy scripts to namenode container for Distributed Cache
    run_command(["docker", "compose", "cp", DEFAULT_MAPPER, f"{HDFS_NAMENODE_HOST}:/tmp/{DEFAULT_MAPPER}"])
    run_command(["docker", "compose", "cp", DEFAULT_REDUCER, f"{HDFS_NAMENODE_HOST}:/tmp/{DEFAULT_REDUCER}"])
    run_command(["docker", "compose", "cp", DEFAULT_PROTOBUF, f"{HDFS_NAMENODE_HOST}:/tmp/{DEFAULT_PROTOBUF}"])

    hadoop_streaming_cmd = [
        "hadoop", "jar", HADOOP_STREAMING_JAR_PATH,
        "-D", "mapred.map.tasks=1", # Use minimal tasks for deterministic output
        "-D", "mapred.reduce.tasks=1",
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
    print("Job finished.")


def validate_output(hdfs_output_path):
    """Downloads HDFS output, parses it, and compares it to the expected result."""
    
    # 1. Download/cat output from HDFS
    cat_cmd = ["docker", "compose", "exec", HDFS_NAMENODE_HOST, "hdfs", "dfs", "-cat", f"{hdfs_output_path}/part-00000"]
    print(f"Retrieving output from HDFS: {hdfs_output_path}/part-00000")

    try:
        output = subprocess.check_output(cat_cmd, stderr=subprocess.PIPE, text=True)
    except subprocess.CalledProcessError as e:
        print(f"Error retrieving output: {e.stderr}")
        return False, {}

    # 2. Parse the output
    actual_output = {}
    
    for line in output.splitlines():
        # Assuming the reducer output format is "KEY\tVALUE"
        if '\t' in line:
            key, value_str = line.split('\t', 1)
            try:
                # Assuming the MapReduce job is WordCount, value is an integer count
                actual_output[key.strip()] = int(value_str.strip())
            except ValueError:
                print(f"Warning: Could not parse value as integer for key '{key}'. Line: '{line}'")
                actual_output[key.strip()] = value_str.strip() # Store as string if parsing fails
        
    print("\n--- Parsed Actual Output ---")
    print(json.dumps(actual_output, indent=2, sort_keys=True))
    print("----------------------------")


    # 3. Compare with expected output
    if Counter(actual_output) == Counter(EXPECTED_OUTPUT):
        print("\n✅ VALIDATION SUCCESS: Actual output matches the expected result.")
        return True, actual_output
    else:
        print("\n❌ VALIDATION FAILURE: Output mismatch!")
        print("Expected:", json.dumps(EXPECTED_OUTPUT, indent=2, sort_keys=True))
        print("Actual:", json.dumps(actual_output, indent=2, sort_keys=True))
        return False, actual_output

def main():
    """Main execution function for correctness test."""
    
    LOCAL_INPUT_FILE = "correctness_input.txt"
    HDFS_INPUT_PATH = "/user/correctness_test/input.txt"
    HDFS_OUTPUT_PATH = "/user/correctness_test/output"

    try:
        setup_test_files(HDFS_INPUT_PATH, HDFS_OUTPUT_PATH, LOCAL_INPUT_FILE)
        submit_and_run_job(HDFS_INPUT_PATH, HDFS_OUTPUT_PATH)
        
        success, _ = validate_output(HDFS_OUTPUT_PATH)
        
        # Cleanup local file
        if os.path.exists(LOCAL_INPUT_FILE):
            os.remove(LOCAL_INPUT_FILE)
            
        if success:
            sys.exit(0)
        else:
            sys.exit(1)

    except RuntimeError as e:
        print(f"\nFATAL ERROR during test execution: {e}")
        sys.exit(1)
    except Exception as e:
        print(f"\nAn unexpected error occurred: {e}")
        sys.exit(1)


if __name__ == '__main__':
    print("\n" + "="*70)
    print("STARTING MAPREDUCE CORRECTNESS VALIDATION TEST")
    print("Test will run a simple WordCount job and compare output against known values.")
    print("NOTE: Ensure 'mapper.py', 'reducer.py', and 'mr_messages_pb2.py' are in the current directory.")
    print("="*70)
    main()
