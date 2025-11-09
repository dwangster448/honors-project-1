import argparse
import sys
import subprocess
import os

HDFS_NAMENODE_HOST = "nn" # As defined in docker-compose.yml
HDFS_NAMENODE_PORT = "9000"
YARN_RESOURCEMANAGER_HOST = "resourcemanager" # As defined in docker-compose.yml

def run_command(cmd, check_output=False):
    """Helper to run shell commands."""
    print(f"Executing: {' '.join(cmd)}")
    try:
        if check_output:
            return subprocess.check_output(cmd, stderr=subprocess.STDOUT, text=True).strip()
        else:
            # Setting capture_output=False so the Hadoop/YARN logs print directly
            subprocess.run(cmd, check=True, text=True) 
        print("Command executed successfully.")
    except subprocess.CalledProcessError as e:
        print(f"Error executing command: {e}")
        # The output is often too long for clean display; we rely on the direct output above
        sys.exit(1)
    except FileNotFoundError:
        print(f"Error: Command '{cmd[0]}' not found. Is Docker/Docker Compose installed?")
        sys.exit(1)
        
def set_replication_factor(hdfs_path, factor):
    """Sets the replication factor for a file or directory on HDFS."""
    #print(f"Setting replication factor for '{hdfs_path}' to {factor}...")
    run_command(["docker", "compose", "exec", HDFS_NAMENODE_HOST, "hdfs", "dfs", "-setrep", "-R", str(factor), hdfs_path])
    print(f"Replication factor successfully set to {factor}.")

def upload_file(source_path, dest_path, repl_factor):
    """
    Uploads a file from local filesystem to HDFS.
    Uses 'docker compose exec' to run the hdfs dfs -put command on the namenode container.
    """
    print(f"Uploading file from local: '{source_path}' to HDFS: '{dest_path}'")
    # Ensure the destination directory exists in HDFS
    dest_dir = os.path.dirname(dest_path)
    if dest_dir and dest_dir != "/":
        run_command(["docker", "compose", "exec", HDFS_NAMENODE_HOST, "hdfs", "dfs", "-mkdir", "-p", dest_dir])

    run_command(["docker", "compose", "cp", source_path, f"{HDFS_NAMENODE_HOST}:/tmp/input_file"])
    
    run_command(["docker", "compose", "exec", HDFS_NAMENODE_HOST, "hdfs", "dfs", "-put", "-f", "/tmp/input_file", dest_path])
    run_command(["docker", "compose", "exec", HDFS_NAMENODE_HOST, "rm", "/tmp/input_file"])
    
    set_replication_factor(dest_path, repl_factor)
    print("File uploaded successfully to HDFS.")


def submit_job(map_script, reduce_script, input_path, output_path, map_tasks, reduce_tasks):
    """
    Submits a MapReduce job to the YARN ResourceManager using Hadoop Streaming.
    """
    #print(f"Checking and deleting existing HDFS output directory: {output_path}")

    # Check if the output directory exists before attempting to delete it
    check_cmd = ["docker", "compose", "exec", HDFS_NAMENODE_HOST, "hdfs", "dfs", "-test", "-d", output_path]
    print(f"Executing: {' '.join(check_cmd)}")
    result = subprocess.run(check_cmd, capture_output=True)

    if result.returncode == 0: # Directory exists
        #print(f"Output directory '{output_path}' exists. Deleting it.")
        run_command(["docker", "compose", "exec", HDFS_NAMENODE_HOST, "hdfs", "dfs", "-rm", "-r", "-skipTrash", output_path])
        #print("Previous output directory cleared.")
    else:
        print(f"Output directory '{output_path}' does not exist or is not a directory. Proceeding.")

    # Copy mapper, reducer, and Protobuf message definition scripts to the namenode container
    run_command(["docker", "compose", "cp", map_script, f"{HDFS_NAMENODE_HOST}:/tmp/mapper.py"])
    run_command(["docker", "compose", "cp", reduce_script, f"{HDFS_NAMENODE_HOST}:/tmp/reducer.py"])
    # run_command(["docker", "compose", "cp", "./mr_messages_pb2.py", f"{HDFS_NAMENODE_HOST}:/tmp/mr_messages_pb2.py"])
    # Copy the generated Protobuf Python file to /tmp as well so it's available to mapper/reducer
    run_command(["docker", "compose", "exec", HDFS_NAMENODE_HOST, "cp", "/mr_messages_pb2.py", "/tmp/mr_messages_pb2.py"])

    # NOTE: If this path is still incorrect for your specific container image, 
    # you may need to adjust it (e.g., to /opt/hadoop/... or /usr/local/hadoop/...).
    HADOOP_STREAMING_JAR_PATH = "/hadoop-3.3.6/share/hadoop/tools/lib/hadoop-streaming-3.3.6.jar"

    # Build the Hadoop streaming command, ensuring generic options come first
    hadoop_streaming_cmd = [
        "hadoop", "jar", HADOOP_STREAMING_JAR_PATH,
        "-D", f"mapred.map.tasks={map_tasks}",
        "-D", f"mapred.reduce.tasks={reduce_tasks}",
        # Generic option to ship files to the distributed cache
        "-files", "/tmp/mapper.py,/tmp/reducer.py,/tmp/mr_messages_pb2.py", #Location of files in namdenode (nn)
        # Streaming-specific options
        "-input", input_path,
        "-output", output_path,
        "-cmdenv", "PYTHONPATH=.", #helps find files and scripts to run NM's task
        "-mapper", "'python3 mapper.py'",
        "-reducer", "'python3 reducer.py'"
    ]

    # Execute the Hadoop streaming command inside the namenode container
    #print("Submitting job via Hadoop Streaming...")
    
    # Execute the command using bash -c to ensure shell variable expansion like $PWD 
    # (if used in future args) and to correctly handle the full command string.
    # The mapper/reducer arguments themselves will be executed by a shell on the task nodes.
    hadoop_streaming_full_cmd_str = " ".join(hadoop_streaming_cmd)
    full_exec_cmd = ["docker", "compose", "exec", HDFS_NAMENODE_HOST, "bash", "-c", hadoop_streaming_full_cmd_str]
    run_command(full_exec_cmd) 
    print("MapReduce job submitted successfully.")


def main():
    parser = argparse.ArgumentParser(description="Client for HDFS operations and MapReduce job submission.")
    subparsers = parser.add_subparsers(dest='command', help='Available commands')

    # Upload command
    upload_parser = subparsers.add_parser('upload', help='Upload a file to HDFS')
    upload_parser.add_argument('--source', required=True, help='Source path on local filesystem')
    upload_parser.add_argument('--dest', required=True, help='Destination path on HDFS (e.g., /data.txt)')
    upload_parser.add_argument('--repl_factor', type=int, default=1, help='HDFS replication factor for the uploaded file (e.g., 1, 2, or 3)')

    # Submit command
    submit_parser = subparsers.add_parser('submit', help='Submit a MapReduce job')
    submit_parser.add_argument('--map_script', required=True, help='Path to the mapper script (e.g., ./mapper.py)')
    submit_parser.add_argument('--reduce_script', required=True, help='Path to the reducer script (e.g., ./reducer.py)')
    submit_parser.add_argument('--input_path', required=True, help='HDFS input path for the job (e.g., /user/input/data.txt)')
    submit_parser.add_argument('--output_path', required=True, help='HDFS output path for the job (e.g., /user/output/results)')
    submit_parser.add_argument('--map_tasks', type=int, default=1, help='Number of map tasks')
    submit_parser.add_argument('--reduce_tasks', type=int, default=1, help='Number of reduce tasks')

    args = parser.parse_args()

    if args.command == 'upload':
        upload_file(args.source, args.dest, args.repl_factor)
    elif args.command == 'submit':
        submit_job(args.map_script, args.reduce_script, args.input_path, args.output_path, args.map_tasks, args.reduce_tasks)
    else:
        parser.print_help()
        sys.exit(1)

if __name__ == '__main__':
    main()
