import grpc
import boss_pb2
import boss_pb2_grpc
import argparse
import sys
import subprocess
import os

import pyarrow as pa
import pyarrow.fs
from hdfs import InsecureClient

MB = 1024 * 1024

# For pyarrow, connect to the HDFS RPC port (9000) on localhost
fs = pa.fs.HadoopFileSystem("localhost", 9000)
# For hdfs.InsecureClient (WebHDFS), connect to the WebHDFS HTTP port (9870) on localhost
client = InsecureClient('http://localhost:9870')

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
        

def upload_file(local_source_path: str, hdfs_dest_path: str, replication_factor: int):
    print(f"Uploading local file '{local_source_path}' to HDFS path '{hdfs_dest_path}' with replication factor {replication_factor}")
    try:
        # The hdfs client takes the HDFS destination path and the local source path
        client.upload(hdfs_dest_path, local_source_path, overwrite=True, replication=replication_factor)
        print("File uploaded successfully to HDFS.")
    except Exception as e:
        print(f"Error uploading file: {e}")
        sys.exit(1)

def parse_mr(filename: str):
    try:
        with open(filename, 'r') as file:
            program_string = file.read()
            # print(type(program_string))
            return program_string
    except FileNotFoundError:
        print(f"Error: The file '{file_path}' was not found.")
    except Exception as e:
        print(f"An error occurred: {e}")

def submit_job(code: str):
    channel = grpc.insecure_channel("localhost:50052")
    stub = boss_pb2_grpc.GenerateJobStub(channel)
    request = boss_pb2.ClientRequest(code=code, input="some random content")
    resp = stub.BossRequest(request)
    print("client response", resp) 
     
def main():
    parser = argparse.ArgumentParser(description="Client for HDFS operations and MapReduce job submission.")
    subparsers = parser.add_subparsers(dest='command', help='Available commands')

    # Upload command TODO needed to upload file to HDFS
    upload_parser = subparsers.add_parser('upload', help='Upload a file to HDFS')
    upload_parser.add_argument('--source', required=True, help='Source path on local filesystem')
    upload_parser.add_argument('--dest', required=True, help='Destination path on HDFS (e.g., /data.txt)')
    upload_parser.add_argument('--repl_factor', type=int, default=1, help='HDFS replication factor for the uploaded file (e.g., 1, 2, or 3)')

    # Submit command
    submit_parser = subparsers.add_parser('submit', help='Submit a MapReduce job')
    submit_parser.add_argument('--map_script', required=True, help='Path to the mapper script (e.g., ./mapper.py)')
    submit_parser.add_argument('--code', required=True, help='name of mapreduce program')
    submit_parser.add_argument('--output_path', required=True, help='HDFS output path for the job (e.g., /user/output/results)')
    submit_parser.add_argument('--map_tasks', type=int, default=1, help='Number of map tasks')
    submit_parser.add_argument('--reduce_tasks', type=int, default=1, help='Number of reduce tasks')

    args = parser.parse_args()

    if args.command == 'upload':
        # Ensure the local source file exists before attempting to upload
        if not os.path.exists(args.source):
            print(f"Error: Local file '{args.source}' not found.")
            sys.exit(1)
        upload_file(args.source, args.dest, args.repl_factor)
    elif args.command == 'submit':
        # This part requires further implementation to align with submit_job(code: str)
        # and the args provided. For now, it's a placeholder.
        print("Submit command is not fully implemented yet.")
        sys.exit(1)
    else:
        # If no command is provided or an unrecognized command, print help and exit.
        parser.print_help()
        sys.exit(1)

if __name__ == '__main__':
    main()
