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
            subprocess.run(cmd, check=True, text=True, capture_output=True)
        print("Command executed successfully.")
    except subprocess.CalledProcessError as e:
        print(f"Error executing command: {e}")
        print(f"Stdout/Stderr: {e.stdout}")
        sys.exit(1)
    except FileNotFoundError:
        print(f"Error: Command '{cmd[0]}' not found. Is Hadoop in your PATH?")
        sys.exit(1)

def upload_file(source_path, dest_path):
    """
    Uploads a file from local filesystem to HDFS.
    Uses 'docker compose exec' to run the hdfs dfs -put command on the namenode container.
    """
    print(f"Uploading file from local: '{source_path}' to HDFS: '{dest_path}'")
    # Ensure the destination directory exists in HDFS
    dest_dir = os.path.dirname(dest_path)
    if dest_dir and dest_dir != "/":
        run_command(["docker", "compose", "exec", HDFS_NAMENODE_HOST, "hdfs", "dfs", "-mkdir", "-p", dest_dir])

    # Copy the local file into the namenode container's /tmp directory first
    # This assumes client.py is run from the root of the project
    run_command(["docker", "compose", "cp", source_path, f"{HDFS_NAMENODE_HOST}:/tmp/input_file"])
    
    # Then move it from the namenode container's /tmp to HDFS
    run_command(["docker", "compose", "exec", HDFS_NAMENODE_HOST, "hdfs", "dfs", "-put", "-f", "/tmp/input_file", dest_path])
    run_command(["docker", "compose", "exec", HDFS_NAMENODE_HOST, "rm", "/tmp/input_file"]) # Clean up temp file in container
    print("File uploaded successfully to HDFS.")


def submit_job(map_script, reduce_script, input_path, output_path, map_tasks, reduce_tasks):
    """
    Submits a MapReduce job to the YARN ResourceManager using Hadoop Streaming.
    Requires the mapper.py and reducer.py to be accessible by the HDFS namenode container
    (or workers, typically distributed via -files option).
    For simplicity, we'll assume they are available in the namenode container's current working directory
    for this example, or copied into HDFS.
    """
    # print("Submitting MapReduce job with the following parameters:")
    # print(f"  Map Script: {map_script}")
    # print(f"  Reduce Script: {reduce_script}")
    # print(f"  Input Path: {input_path}")
    # print(f"  Output Path: {output_path}")
    # print(f"  Map Tasks: {map_tasks}")
    # print(f"  Reduce Tasks: {reduce_tasks}")
    
    print(f"Checking and deleting existing HDFS output directory: {output_path}")

    # Check if the output directory exists before attempting to delete it
    check_cmd = ["docker", "compose", "exec", HDFS_NAMENODE_HOST, "hdfs", "dfs", "-test", "-d", output_path]
    print(f"Executing: {' '.join(check_cmd)}")
    # Use subprocess.run directly with check=False to handle non-existent directory gracefully
    result = subprocess.run(check_cmd, capture_output=True)

    if result.returncode == 0: # Directory exists
        print(f"Output directory '{output_path}' exists. Deleting it.")
        run_command(["docker", "compose", "exec", HDFS_NAMENODE_HOST, "hdfs", "dfs", "-rm", "-r", "-skipTrash", output_path])
        print("Previous output directory cleared.")
    else:
        print(f"Output directory '{output_path}' does not exist or is not a directory. Proceeding.")

    # Copy mapper and reducer scripts to the namenode container
    run_command(["docker", "compose", "cp", map_script, f"{HDFS_NAMENODE_HOST}:/tmp/mapper.py"])
    run_command(["docker", "compose", "cp", reduce_script, f"{HDFS_NAMENODE_HOST}:/tmp/reducer.py"])

    # Build the Hadoop streaming command
    hadoop_streaming_cmd = [
        "hadoop", "jar", "$HADOOP_HOME/share/hadoop/tools/lib/hadoop-streaming-3.3.6.jar",
        "-D", f"mapred.map.tasks={map_tasks}",
        "-D", f"mapred.reduce.tasks={reduce_tasks}",
        "-input", input_path,
        "-output", output_path,
        "-mapper", "python3 /tmp/mapper.py",
        "-reducer", "python3 /tmp/reducer.py"
    ]

    # Execute the Hadoop streaming command inside the namenode container
    print("Submitting job via Hadoop Streaming...")
    # Join the Hadoop streaming command parts into a single string                           
    hadoop_streaming_full_cmd_str = " ".join(hadoop_streaming_cmd)                           
    # Execute the Hadoop streaming command inside the namenode container via sh -c           
    run_command(["docker", "compose", "exec", HDFS_NAMENODE_HOST, "sh", "-c", hadoop_streaming_full_cmd_str]) 
    print("MapReduce job submitted successfully.")


def main():
    parser = argparse.ArgumentParser(description="Client for HDFS operations and MapReduce job submission.")
    subparsers = parser.add_subparsers(dest='command', help='Available commands')

    # Upload command
    upload_parser = subparsers.add_parser('upload', help='Upload a file to HDFS')
    upload_parser.add_argument('--source', required=True, help='Source path on local filesystem')
    upload_parser.add_argument('--dest', required=True, help='Destination path on HDFS (e.g., /data.txt)')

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
        upload_file(args.source, args.dest)
    elif args.command == 'submit':
        submit_job(args.map_script, args.reduce_script, args.input_path, args.output_path, args.map_tasks, args.reduce_tasks)
    else:
        parser.print_help()
        sys.exit(1)

if __name__ == '__main__':
    main()
