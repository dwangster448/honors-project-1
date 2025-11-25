import grpc
import boss_pb2
import boss_pb2_grpc
import argparse
import sys
import subprocess
import os

# import pyarrow as pa
# import pyarrow.fs
from hdfs import InsecureClient

MB = 1024 * 1024

# fs = pa.fs.HadoopFileSystem("localhost", 9000)
client = InsecureClient('http://localhost:9870')

def upload_file(source_path: str):
    print(f"/{source_path}")
    # with fs.open(f"{source_path}", 'wb') as f:
    client.upload(
        hdfs_path=f"/{source_path}",
        local_path=source_path,
        overwrite=True
    )
    # with open(source_path, 'r') as file:
    #     with fs.open_output_stream(f"/{source_path}", overwrite=True) as hdfs_file:
    #         buffer = file.read()
    #         hdfs_file.write(buffer)
        
    print("File uploaded successfully to HDFS.")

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

def submit_job(mr_location: str, input_location: str, output_location: str, mappers: int, reducers: int):
    code = parse_mr(mr_location)
    
    channel = grpc.insecure_channel("localhost:50052")
    stub = boss_pb2_grpc.GenerateJobStub(channel)
    print("mr program:", mr_location)
    print("input:", input_location)
    print("output:", output_location)
    request = boss_pb2.ClientRequest(code=code, input=input_location, output=output_location, map=mappers, reduce=reducers)
    resp = stub.BossRequest(request)
    print("client response", resp) 
     
def main():
    parser = argparse.ArgumentParser(description="Client for HDFS operations and MapReduce job submission.")
    subparsers = parser.add_subparsers(dest='command', help='Available commands')

    # Upload command TODO needed to upload file to HDFS
    # upload_parser = subparsers.add_parser('upload', help='Upload a file to HDFS')
    # upload_parser.add_argument('--source', required=True, help='Source path on local filesystem')
    # upload_parser.add_argument('--dest', required=True, help='Destination path on HDFS (e.g., /data.txt)')
    # upload_parser.add_argument('--repl_factor', type=int, default=1, help='HDFS replication factor for the uploaded file (e.g., 1, 2, or 3)')

    # Submit command
    submit_parser = subparsers.add_parser('submit', help='Submit a MapReduce job')
    submit_parser.add_argument('--mr_location', required=True, help='mapreduce filepath')
    submit_parser.add_argument('--source', required=True, help='path of file in HDFS')
    submit_parser.add_argument('--output', required=True, help='HDFS directory output path for the job (e.g., /user/output/)')
    submit_parser.add_argument('--map', type=int, default=1, help='Number of map tasks')
    submit_parser.add_argument('--reduce', type=int, default=1, help='Number of reduce tasks')

    args = parser.parse_args()

    # if args.command == 'upload':
    #     upload_file(args.source, args.dest, args.repl_factor)
    # elif args.command == 'submit':
    #     submit_job(args.map_script, args.reduce_script, args.input_path, args.output_path, args.map_tasks, args.reduce_tasks)
    # else:
    #     parser.print_help()
    #     sys.exit(1)
    
    submit_job(args.mr_location, args.source, args.output, args.map, args.reduce)
    # submit_job(args.mr_location, args.source, args.output, args.map_tasks, args.reduce_tasks)
if __name__ == '__main__':
    main()
