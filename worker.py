import grpc
from concurrent import futures
import mr_messages_pb2
import mr_messages_pb2_grpc
import string
import socket
from collections import Counter

import pyarrow as pa
import pyarrow.fs as fs

import os

hdfs = pa.fs.HadoopFileSystem("nn", 9000)

hostname = socket.gethostname()
print("Container Hostname:", hostname)  

def retrieve(worker: str, file_location: str):   
    try: 
        channel = grpc.insecure_channel(f"{worker}:50051") ###
        stub = mr_messages_pb2_grpc.GenerateWorkStub(channel)
        print("sending request")
        request = mr_messages_pb2.ShuffleRequest(worker=worker, filename=file_location)
        resp = stub.Shuffle(request, timeout=5) 
        return resp
    
    except grpc.RpcError as e:
        print(f"gRPC error for task: {e}")
        return None
    except Exception as e:
        print(f"Unexpected error for task: {e}")
        return None

class GenerateWorkServicer(mr_messages_pb2_grpc.GenerateWorkServicer):
    def GenerateMap(self, request, context):
        code = request.code
        file = request.file
        
        print("RECEIVED")
        print(code)
        print(file)
        
        num_reducers = request.reduce
        locations = []
        
        functions = {}
        exec(code, globals(), functions) #globals() provide namespace (mapping of (ex; variable, function, class) names to objects (imports)
        mapper = functions['mapper']
        try:     
            word_list = functions['mapper'](file)
            
            partitions = {i: [] for i in range(num_reducers)}
            
            for word, count in word_list:
                partition = hash(word) % num_reducers
                partitions[partition].append((word, count))
                
            print(partitions)
            
            for partition_id, writable in partitions.items():
                if not writable:
                    continue 
                
                local_filename = f"/{partition_id}.txt"
                with open(local_filename, 'w') as f: #### TODO set to 'a' once reduce works
                    for word, count in writable: ####
                        f.write(f"{word}\t{count}\n") ####

                if partition_id not in locations:
                    locations.append(int(partition_id))
                    
        except grpc.RpcError as e:
            print(f"gRPC error for task: {e}")
            return mr_messages_pb2.Location(state="FAILURE", locations=[])    
        except Exception as e:
            print({e})
            return mr_messages_pb2.Location(state="FAILURE", locations=[])
        print("locations:\n",locations)
        return mr_messages_pb2.Location(state="SUCCESS", locations=locations)
    
    def GenerateReduce(self, request, context):
        code = request.code
        nodes = request.nodes
        partition_id = request.partition
        output_path = request.output
        
        print("RECEIVED")
        print(code)
        print(nodes)
        print(partition_id)
        user_defined_output = "/output"
        
        functions = {}
        exec(code, globals(), functions) #globals() provide namespace (mapping of (ex; variable, function, class) names to objects (imports)
        reducer = functions['reducer']
        try:
            content = []
            for node in nodes:
                if node == hostname:
                    print(f"Retrieving /{partition_id}.txt on {node} locally")
                    location = f"/{partition_id}.txt"
                    with open(location, 'r') as f:
                        file_content = f.read().strip()
                        if file_content:
                            lines = file_content.split('\n')
                            content.extend(lines)

                        os.remove(location)
                        print(f"Deleted local file: {location}")
                else:
                    print(f"Retrieving /{partition_id}.txt on {node} via rpc")
                    location = f"/{partition_id}.txt"
                    resp = retrieve(node, location)
                    if resp.state == "SUCCESS":
                        lines = resp.content.strip().split('\n')
                        content.extend(lines)
                    
            print("content:\n", content)
            
            word_count = functions['reducer'](content)
            print("word_count:\n", word_count)
            
            try:
                hdfs.create_dir(output_path)
            except Exception as e:
                # Directory might already exist, which is fine
                print(f"Note: {e}")
                
            hdfs_output_path = os.path.join(output_path,f"{partition_id}")
            print("path output:",hdfs_output_path)
            output_content = ""
            for word, count in word_count.items():
                output_content += f"{word}\t{count}\n"
                
            with hdfs.open_output_stream(hdfs_output_path) as f:
                f.write(output_content.encode('utf-8'))
            
            print("Returning:", hdfs_output_path)
            return mr_messages_pb2.ReduceLocation(state="SUCCESS", location=hdfs_output_path)
        except grpc.RpcError as e:
            print(f"gRPC error for task: {e}")
            return mr_messages_pb2.ReduceLocation(state="FAILURE", location="")
        except Exception as e:
            print({e})
            return mr_messages_pb2.ReduceLocation(state="FAILURE", location="")
        
    def Shuffle(self, request, context):
        file = request.filename
        print(f"Retrieving data from {file}")
        try:
            with open(file, 'r') as f:
                content = f.read()
                print(content)
                
                os.remove(file)
                print(f"Deleted file: {file}")
                
            return mr_messages_pb2.Data(state="SUCCESS", content=content)
        except grpc.RpcError as e:
            print(f"gRPC error for task: {e}")
            return mr_messages_pb2.Data(state="FAILURE", content="")
        except Exception as e:
            print({e})
            return mr_messages_pb2.Location(state="FAILURE", content="")
        
        
        
def serve():
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=10))
    mr_messages_pb2_grpc.add_GenerateWorkServicer_to_server(GenerateWorkServicer(), server)
    server.add_insecure_port("[::]:50051")
    server.start()
    server.wait_for_termination()
    
if __name__ == '__main__':
    serve()