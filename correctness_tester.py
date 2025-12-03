import subprocess                                                                                               
import os                                                                                                       
import time                                                                                                     
import re                                                                                                       
from collections import Counter                                                                                 
                                                                                                                
# --- Configuration ---                                                                                         
HDFS_NAMENODE_CONTAINER = "h1-nn-1" # Name of the HDFS NameNode container                                       
HDFS_NAMENODE_HOST = "nn"          # Hostname within the Docker network (used for hdfs:// URLs)                 
HDFS_PORT = 9000                   # HDFS NameNode RPC port                                                     
HDFS_HTTP_PORT = 9870              # HDFS NameNode HTTP port (not directly used by this script for HDFS access, 
                                                                                                                
CLIENT_SCRIPT = "client.py"        # Path to the client.py script                                               
MR_SCRIPT = "mr.py"                # Path to the MapReduce script (containing mapper/reducer functions)         
                                                                                                                
LOCAL_INPUT_FILENAME = "test_input.txt" # Temporary local input file                                            
HDFS_INPUT_PATH = "/input.txt"      # Path for input file in HDFS (on namenode local fs and in HDFS)            
HDFS_OUTPUT_DIR = "/output"         # Directory for MapReduce output in HDFS                                    
                                                                                                                
MAP_TASKS = 4                                                                                                   
REDUCE_TASKS = 2                                                                                                
                                                                                                                
# --- Test Data ---                                                                                             
TEST_INPUT_LINES = [                                                                                            
    "hello world",                                                                                              
    "world is beautiful",                                                                                       
    "hello again",                                                                                              
    "again again"                                                                                               
]                                                                                                               
                                                                                                                
# Expected output for a standard Word Count on TEST_INPUT_LINES                                                 
# (assuming mr.py will produce output in "word\tcount" format)                                                  
EXPECTED_OUTPUT = {                                                                                             
    "hello": 2,                                                                                                 
    "world": 2,                                                                                                 
    "is": 1,                                                                                                    
    "beautiful": 1,                                                                                             
    "again": 3                                                                                                  
}                                                                                                               
                                                                                                                
# --- Helper Functions ---                                                                                      
def run_command(cmd, check_output=False, suppress_error_output=False):                                          
    """Executes a shell command."""                                                                             
    print(f"Running command: {' '.join(cmd)}")                                                                  
    try:                                                                                                        
        if check_output:                                                                                        
            result = subprocess.run(cmd, capture_output=True, text=True, check=True)                            
            return result.stdout.strip()                                                                        
        else:                                                                                                   
            # If not checking output, let stderr go to console unless suppressed                                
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
                                                                                                                
def prepare_test_environment():                                                                                 
    """                                                                                                         
    Creates a local input file, copies it to the NameNode container,                                            
    and then copies it into HDFS.                                                                               
    """                                                                                                         
    print("\n--- Preparing test environment ---")                                                               
                                                                                                                
    # 1. Create local input file                                                                                
    with open(LOCAL_INPUT_FILENAME, "w") as f:                                                                  
        for line in TEST_INPUT_LINES:                                                                           
            f.write(line + "\n")                                                                                
    print(f"Created local input file: {LOCAL_INPUT_FILENAME}")                                                  
                                                                                                                
    # 2. Copy local file to NameNode container                                                                  
    run_command(["docker", "cp", LOCAL_INPUT_FILENAME, f"{HDFS_NAMENODE_CONTAINER}:{HDFS_INPUT_PATH}"])         
    print(f"Copied {LOCAL_INPUT_FILENAME} to {HDFS_NAMENODE_CONTAINER}:{HDFS_INPUT_PATH}")                      
                                                                                                                
    # 3. Copy file from NameNode local FS to HDFS                                                               
    # Ensure HDFS directory for input exists (and delete previous input if any)                                 
    run_command(["docker", "exec", "-it", HDFS_NAMENODE_CONTAINER, "hdfs", "dfs", "-rm", "-f", HDFS_INPUT_PATH],
suppress_error_output=True)                                                                                     
    run_command(["docker", "exec", "-it", HDFS_NAMENODE_CONTAINER, "hdfs", "dfs", "-mkdir", "-p",               
os.path.dirname(HDFS_INPUT_PATH)], suppress_error_output=True)                                                  
    run_command(["docker", "exec", "-it", HDFS_NAMENODE_CONTAINER, "hdfs", "dfs", "-cp", HDFS_INPUT_PATH,       
f"hdfs://{HDFS_NAMENODE_HOST}:{HDFS_PORT}{HDFS_INPUT_PATH}"])                                                   
    print(f"Copied {HDFS_INPUT_PATH} from NameNode local FS to HDFS.")                                          
                                                                                                                
def submit_mapreduce_job():                                                                                     
    """                                                                                                         
    Submits the MapReduce job using client.py and returns the output locations.                                 
    """                                                                                                         
    print("\n--- Submitting MapReduce job ---")                                                                 
    cmd = [                                                                                                     
        "python3", CLIENT_SCRIPT, "submit",                                                                     
        f"--mr_location={MR_SCRIPT}",                                                                           
        f"--source={HDFS_INPUT_PATH}",                                                                          
        f"--output={HDFS_OUTPUT_DIR}",                                                                          
        f"--map={MAP_TASKS}",                                                                                   
        f"--reduce={REDUCE_TASKS}"                                                                              
    ]                                                                                                           
                                                                                                                
    output_raw = run_command(cmd, check_output=True)                                                            
    print(f"Client raw output:\n{output_raw}")                                                                  
                                                                                                                
    output_locations = []                                                                                       
    # Parse the client.py output to extract HDFS output paths                                                   
    # Expecting lines like: locations: "/output/0"                                                              
    locations_pattern = re.compile(r'locations:\s*"([^"]+)"')                                                   
    matches = locations_pattern.findall(output_raw)                                                             
    output_locations.extend(matches)                                                                            
                                                                                                                
    if not output_locations:                                                                                    
        print("Error: Could not parse output locations from client.py response.")                               
        if "state: \"FAILURE\"" in output_raw:                                                                  
            print("MapReduce job submission reported FAILURE by the boss.")                                     
        raise ValueError("Failed to get output locations or job failed.")                                       
                                                                                                                
    print(f"MapReduce job submitted. Output expected in: {output_locations}")                                   
    return output_locations                                                                                     
                                                                                                                
def retrieve_and_parse_hdfs_output(output_locations):                                                           
    """                                                                                                         
    Retrieves the MapReduce output from HDFS and parses it into a Counter object.                               
    Assumes output format "word\tcount" per line.                                                               
    """                                                                                                         
    print("\n--- Retrieving and parsing HDFS output ---")                                                       
    actual_output = Counter()                                                                                   
                                                                                                                
    if not output_locations:                                                                                    
        print("No output locations provided to retrieve.")                                                      
        return actual_output                                                                                    
                                                                                                                
    for location in output_locations:                                                                           
        hdfs_path = f"hdfs://{HDFS_NAMENODE_HOST}:{HDFS_PORT}{location}"                                        
                                                                                                                
        print(f"Attempting to retrieve output from: {hdfs_path}")                                               
        try:                                                                                                    
            cmd = ["docker", "exec", "-it", HDFS_NAMENODE_CONTAINER, "hdfs", "dfs", "-cat", hdfs_path]          
            output_content = run_command(cmd, check_output=True)                                                
                                                                                                                
            for line in output_content.splitlines():                                                            
                line = line.strip()                                                                             
                if line:                                                                                        
                    parts = line.split('\t')                                                                    
                    if len(parts) == 2:                                                                         
                        word = parts[0]                                                                         
                        try:                                                                                    
                            count = int(parts[1])                                                               
                            actual_output[word] += count                                                        
                        except ValueError:                                                                      
                            print(f"Warning: Could not parse count for word '{word}' in line: {line}")          
                    else:                                                                                       
                        print(f"Warning: Unexpected line format in HDFS output '{hdfs_path}': {line}")          
        except subprocess.CalledProcessError as e:                                                              
            print(f"Error retrieving output from {hdfs_path}: {e.stderr.strip()}")                              
            print(f"If the file doesn't exist, it might indicate a job failure or incorrect output path.")      
            # Do not re-raise, try to get other partitions if any                                               
        except Exception as e:                                                                                  
            print(f"An unexpected error occurred while retrieving/parsing {hdfs_path}: {e}")                    
                                                                                                                
    print(f"Parsed HDFS output: {dict(actual_output)}")                                                         
    return actual_output                                                                                        
                                                                                                                
def validate_results(actual_output, expected_output):                                                           
    """Compares the actual output with the expected output."""                                                  
    print("\n--- Validating results ---")                                                                       
    expected_counter = Counter(expected_output) # Convert expected_output dict to Counter for comparison        
                                                                                                                
    if actual_output == expected_counter:                                                                       
        print("Correctness Test: SUCCESS")                                                                      
        return True                                                                                             
    else:                                                                                                       
        print("Correctness Test: FAILURE")                                                                      
        print(f"Expected: {dict(expected_counter)}")                                                            
        print(f"Actual:   {dict(actual_output)}")                                                               
                                                                                                                
        # Detailed diff for easier debugging                                                                    
        all_keys = set(expected_counter.keys()) | set(actual_output.keys())                                     
        for key in sorted(list(all_keys)):                                                                      
            exp_val = expected_counter.get(key, 0)                                                              
            act_val = actual_output.get(key, 0)                                                                 
            if exp_val != act_val:                                                                              
                print(f"  Mismatch for '{key}': Expected {exp_val}, Got {act_val}")                             
            elif key in expected_counter and key in actual_output:                                              
                print(f"  Match for '{key}': {exp_val}")                                                        
                                                                                                                
        return False                                                                                            
                                                                                                                
def cleanup_test_environment():                                                                                 
    """Cleans up local and HDFS test files."""                                                                  
    print("\n--- Cleaning up test environment ---")                                                             
                                                                                                                
    # Remove local input file                                                                                   
    if os.path.exists(LOCAL_INPUT_FILENAME):                                                                    
        os.remove(LOCAL_INPUT_FILENAME)                                                                         
        print(f"Removed local file: {LOCAL_INPUT_FILENAME}")                                                    
                                                                                                                
    # Remove HDFS input file and output directory                                                               
    # Use -skipTrash to permanently delete                                                                      
    run_command(["docker", "exec", "-it", HDFS_NAMENODE_CONTAINER, "hdfs", "dfs", "-rm", "-f", "-skipTrash",    
HDFS_INPUT_PATH], suppress_error_output=True)                                                                   
    print(f"Attempted to remove HDFS input file: {HDFS_INPUT_PATH}")                                            
                                                                                                                
    run_command(["docker", "exec", "-it", HDFS_NAMENODE_CONTAINER, "hdfs", "dfs", "-rm", "-r", "-f",            
"-skipTrash", HDFS_OUTPUT_DIR], suppress_error_output=True)                                                     
    print(f"Attempted to remove HDFS output directory: {HDFS_OUTPUT_DIR}")                                      
                                                                                                                
def main():                                                                                                     
    exit_code = 1 # Assume failure by default                                                                   
    try:                                                                                                        
        # Before running this script, ensure your Docker containers are running,                                
        # for example, using:                                                                                   
        # docker-compose --profile separated up -d                                                              
        # or                                                                                                    
        # docker-compose --profile combined up -d                                                               
                                                                                                                
        prepare_test_environment()                                                                              
        output_locations = submit_mapreduce_job()                                                               
                                                                                                                
        # Give a small buffer time for HDFS writes to settle if needed, though client.py should block           
        # until the job is completed by the boss.                                                               
        time.sleep(1)                                                                                           
                                                                                                                
        actual_output = retrieve_and_parse_hdfs_output(output_locations)                                        
                                                                                                                
        if validate_results(actual_output, EXPECTED_OUTPUT):                                                    
            print("\n--- MapReduce Correctness Test PASSED ---")                                                
            exit_code = 0                                                                                       
        else:                                                                                                   
            print("\n--- MapReduce Correctness Test FAILED ---")                                                
            exit_code = 1                                                                                       
                                                                                                                
    except Exception as e:                                                                                      
        print(f"\nAn unhandled error occurred during the test: {e}")                                            
        exit_code = 1                                                                                           
    finally:                                                                                                    
        cleanup_test_environment()                                                                              
                                                                                                                
    return exit_code                                                                                            
                                                                                                                
if __name__ == "__main__":                                                                                      
    exit(main()) import subprocess
import os
import time
import re
from collections import Counter

# --- Configuration ---
HDFS_NAMENODE_CONTAINER = "h1-nn-1" # Name of the HDFS NameNode container
HDFS_NAMENODE_HOST = "nn"          # Hostname within the Docker network (used for hdfs:// URLs)
HDFS_PORT = 9000                   # HDFS NameNode RPC port
HDFS_HTTP_PORT = 9870              # HDFS NameNode HTTP port (not directly used by this script for HDFS access, but useful for context)

CLIENT_SCRIPT = "client.py"        # Path to the client.py script
MR_SCRIPT = "mr.py"                # Path to the MapReduce script (containing mapper/reducer functions)

LOCAL_INPUT_FILENAME = "test_input.txt" # Temporary local input file
HDFS_INPUT_PATH = "/input.txt"      # Path for input file in HDFS (on namenode local fs and in HDFS)
HDFS_OUTPUT_DIR = "/output"         # Directory for MapReduce output in HDFS

MAP_TASKS = 4
REDUCE_TASKS = 2

# --- Test Data ---
TEST_INPUT_LINES = [
    "hello world",
    "world is beautiful",
    "hello again",
    "again again"
]

# Expected output for a standard Word Count on TEST_INPUT_LINES
# (assuming mr.py will produce output in "word\tcount" format)
EXPECTED_OUTPUT = {
    "hello": 2,
    "world": 2,
    "is": 1,
    "beautiful": 1,
    "again": 3
}

# --- Helper Functions ---
def run_command(cmd, check_output=False, suppress_error_output=False):
    """Executes a shell command."""
    print(f"Running command: {' '.join(cmd)}")
    try:
        if check_output:
            result = subprocess.run(cmd, capture_output=True, text=True, check=True)
            return result.stdout.strip()
        else:
            # If not checking output, let stderr go to console unless suppressed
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

def prepare_test_environment():
    """
    Creates a local input file, copies it to the NameNode container,
    and then copies it into HDFS.
    """
    print("\n--- Preparing test environment ---")
    
    # 1. Create local input file
    with open(LOCAL_INPUT_FILENAME, "w") as f:
        for line in TEST_INPUT_LINES:
            f.write(line + "\n")
    print(f"Created local input file: {LOCAL_INPUT_FILENAME}")

    # 2. Copy local file to NameNode container
    run_command(["docker", "cp", LOCAL_INPUT_FILENAME, f"{HDFS_NAMENODE_CONTAINER}:{HDFS_INPUT_PATH}"])
    print(f"Copied {LOCAL_INPUT_FILENAME} to {HDFS_NAMENODE_CONTAINER}:{HDFS_INPUT_PATH}")

    # 3. Copy file from NameNode local FS to HDFS
    # Ensure HDFS directory for input exists (and delete previous input if any)
    run_command(["docker", "exec", "-it", HDFS_NAMENODE_CONTAINER, "hdfs", "dfs", "-rm", "-f", HDFS_INPUT_PATH], suppress_error_output=True)
    run_command(["docker", "exec", "-it", HDFS_NAMENODE_CONTAINER, "hdfs", "dfs", "-mkdir", "-p", os.path.dirname(HDFS_INPUT_PATH)], suppress_error_output=True)
    run_command(["docker", "exec", "-it", HDFS_NAMENODE_CONTAINER, "hdfs", "dfs", "-cp", HDFS_INPUT_PATH, f"hdfs://{HDFS_NAMENODE_HOST}:{HDFS_PORT}{HDFS_INPUT_PATH}"])
    print(f"Copied {HDFS_INPUT_PATH} from NameNode local FS to HDFS.")

def submit_mapreduce_job():
    """
    Submits the MapReduce job using client.py and returns the output locations.
    """
    print("\n--- Submitting MapReduce job ---")
    cmd = [
        "python3", CLIENT_SCRIPT, "submit",
        f"--mr_location={MR_SCRIPT}",
        f"--source={HDFS_INPUT_PATH}",
        f"--output={HDFS_OUTPUT_DIR}",
        f"--map={MAP_TASKS}",
        f"--reduce={REDUCE_TASKS}"
    ]
    
    output_raw = run_command(cmd, check_output=True)
    print(f"Client raw output:\n{output_raw}")

    output_locations = []
    # Parse the client.py output to extract HDFS output paths
    # Expecting lines like: locations: "/output/0"
    locations_pattern = re.compile(r'locations:\s*"([^"]+)"')
    matches = locations_pattern.findall(output_raw)
    output_locations.extend(matches)
    
    if not output_locations:
        print("Error: Could not parse output locations from client.py response.")
        if "state: \"FAILURE\"" in output_raw:
            print("MapReduce job submission reported FAILURE by the boss.")
        raise ValueError("Failed to get output locations or job failed.")
        
    print(f"MapReduce job submitted. Output expected in: {output_locations}")
    return output_locations

def retrieve_and_parse_hdfs_output(output_locations):
    """
    Retrieves the MapReduce output from HDFS and parses it into a Counter object.
    Assumes output format "word\tcount" per line.
    """
    print("\n--- Retrieving and parsing HDFS output ---")
    actual_output = Counter()
    
    if not output_locations:
        print("No output locations provided to retrieve.")
        return actual_output

    for location in output_locations:
        hdfs_path = f"hdfs://{HDFS_NAMENODE_HOST}:{HDFS_PORT}{location}"
        
        print(f"Attempting to retrieve output from: {hdfs_path}")
        try:
            cmd = ["docker", "exec", "-it", HDFS_NAMENODE_CONTAINER, "hdfs", "dfs", "-cat", hdfs_path]
            output_content = run_command(cmd, check_output=True)
            
            for line in output_content.splitlines():
                line = line.strip()
                if line:
                    parts = line.split('\t')
                    if len(parts) == 2:
                        word = parts[0]
                        try:
                            count = int(parts[1])
                            actual_output[word] += count
                        except ValueError:
                            print(f"Warning: Could not parse count for word '{word}' in line: {line}")
                    else:
                        print(f"Warning: Unexpected line format in HDFS output '{hdfs_path}': {line}")
        except subprocess.CalledProcessError as e:
            print(f"Error retrieving output from {hdfs_path}: {e.stderr.strip()}")
            print(f"If the file doesn't exist, it might indicate a job failure or incorrect output path.")
            # Do not re-raise, try to get other partitions if any
        except Exception as e:
            print(f"An unexpected error occurred while retrieving/parsing {hdfs_path}: {e}")
            
    print(f"Parsed HDFS output: {dict(actual_output)}")
    return actual_output

def validate_results(actual_output, expected_output):
    """Compares the actual output with the expected output."""
    print("\n--- Validating results ---")
    expected_counter = Counter(expected_output) # Convert expected_output dict to Counter for comparison
    
    if actual_output == expected_counter:
        print("Correctness Test: SUCCESS")
        return True
    else:
        print("Correctness Test: FAILURE")
        print(f"Expected: {dict(expected_counter)}")
        print(f"Actual:   {dict(actual_output)}")
        
        # Detailed diff for easier debugging
        all_keys = set(expected_counter.keys()) | set(actual_output.keys())
        for key in sorted(list(all_keys)):
            exp_val = expected_counter.get(key, 0)
            act_val = actual_output.get(key, 0)
            if exp_val != act_val:
                print(f"  Mismatch for '{key}': Expected {exp_val}, Got {act_val}")
            elif key in expected_counter and key in actual_output:
                print(f"  Match for '{key}': {exp_val}")

        return False

def cleanup_test_environment():
    """Cleans up local and HDFS test files."""
    print("\n--- Cleaning up test environment ---")
    
    # Remove local input file
    if os.path.exists(LOCAL_INPUT_FILENAME):
        os.remove(LOCAL_INPUT_FILENAME)
        print(f"Removed local file: {LOCAL_INPUT_FILENAME}")

    # Remove HDFS input file and output directory
    # Use -skipTrash to permanently delete
    run_command(["docker", "exec", "-it", HDFS_NAMENODE_CONTAINER, "hdfs", "dfs", "-rm", "-f", "-skipTrash", HDFS_INPUT_PATH], suppress_error_output=True)
    print(f"Attempted to remove HDFS input file: {HDFS_INPUT_PATH}")

    run_command(["docker", "exec", "-it", HDFS_NAMENODE_CONTAINER, "hdfs", "dfs", "-rm", "-r", "-f", "-skipTrash", HDFS_OUTPUT_DIR], suppress_error_output=True)
    print(f"Attempted to remove HDFS output directory: {HDFS_OUTPUT_DIR}")

def main():
    exit_code = 1 # Assume failure by default
    try:
        # Before running this script, ensure your Docker containers are running,
        # for example, using:
        # docker-compose --profile separated up -d
        # or
        # docker-compose --profile combined up -d

        prepare_test_environment()
        output_locations = submit_mapreduce_job()
        
        # Give a small buffer time for HDFS writes to settle if needed, though client.py should block
        # until the job is completed by the boss.
        time.sleep(1) 
        
        actual_output = retrieve_and_parse_hdfs_output(output_locations)
        
        if validate_results(actual_output, EXPECTED_OUTPUT):
            print("\n--- MapReduce Correctness Test PASSED ---")
            exit_code = 0
        else:
            print("\n--- MapReduce Correctness Test FAILED ---")
            exit_code = 1
            
    except Exception as e:
        print(f"\nAn unhandled error occurred during the test: {e}")
        exit_code = 1
    finally:
        cleanup_test_environment()
    
    return exit_code

if __name__ == "__main__":
    exit(main())
