import grpc
from concurrent import futures
import mr_messages_pb2
import mr_messages_pb2_grpc
import boss_pb2
import boss_pb2_grpc

import inspect
import string
import os
import ast
import io

import pyarrow as pa
import pyarrow.fs as fs
hdfs = pa.fs.HadoopFileSystem("nn", 9000)

# from hdfs import InsecureClient

# client = InsecureClient('http://nn:9000')

STATE = {"IDLE","INPROGRESS","COMPLETED"}
WORKERS = {"worker-1":"IDLE","worker-2":"IDLE","worker-3":"IDLE","worker-4":"IDLE"}

code = """
def mapper(content):
    word_list = []
    words = content.lower().split()
    for word in words:
        cleaned_word = word.strip(string.punctuation)
        if cleaned_word:
            word_list.append((cleaned_word, 1))         
    return (word_list)
    
def reducer(key, value):      
    return (str(value),1)
"""

def parse_mr(function_name: str, code: str):
    print("function: parse_mr")
    #print(code)
    tree = ast.parse(code)
    target_node = None
    for node in tree.body:
        if node.name == function_name:
            target_node = node
            break
    source_segment = ast.get_source_segment(code, target_node)
    print("mapper", source_segment)
    return source_segment

def worker(code: str, content: str, worker: str):    
    channel = grpc.insecure_channel(f"{worker}:50051")
    # channel = grpc.insecure_channel("localhost:50051")
    stub = mr_messages_pb2_grpc.GenerateWorkStub(channel)
    print("sending request")
    request = mr_messages_pb2.Code(code=code, file=content)
    resp = stub.GenerateMap(request) 
    return (resp)
    
def split_file(file_path: str, num_chunks: int):
    try:
        # statinfo = os.stat(file_path)
        # print(statinfo.st_size)
            
        # if statinfo.st_size < chunk_size:
        if False:
            print()
        else:    
            with hdfs.open_input_file("/input.txt") as f:
                reader = io.TextIOWrapper(io.BufferedReader(f))
                # for i in range(1,mappers):
                #     print(i, file.readlines(1))
                # file.seek(0)
                
                content = reader.read().strip()
                # print(content)
                
                words = content.split()
                
                total_words = len(words)
                base_chunk_size = total_words // num_chunks
                remainder = total_words % num_chunks

                chunks = []
                current_index = 0
                for i in range(num_chunks):
                    chunk_size = base_chunk_size
                    if i < remainder:
                        chunk_size += 1 
                    
                    chunk = words[current_index : current_index + chunk_size]
                    chunks.append(chunk)
                    current_index += chunk_size

                # for i, chunk in enumerate(chunks):
                    # print(f"Chunk {i+1}: {chunk}")
                # result = worker("mapper", str(chunks[i]))
                
                return chunks
    except FileNotFoundError:
        print(f"Error: The file '{file_path}' was not found.")
    except Exception as e:
        print(f"An error occurred: {e}")

def assign(task: str, content: str):
    results = []
    for i in range(1):
        result = worker(task, content)
        if result.state == "SUCCESS":
            results.append(result.state)
        
    return (results)

def select_worker(): #TODO lock atomicity when assigning worker to task
    for worker, state in WORKERS.items():
        if state == "IDLE" or state == "COMPLETED":
            return worker
    return None
        
class GenerateJobServicer(boss_pb2_grpc.GenerateJobServicer):
    def BossRequest(self, request, context):
        client_code = request.code
        # print(client_code)
        file_path = "/input.txt"
        mappers, num_chunks = 4, 4
        chunk_size=4096
        content = "hello world there how are you"
        # chunks = [['hello', 'world'], ['world', 'is'], ['beautiful', 'hello'], ['again']]
                
        tasks = {}
        try:
            #Start map tasks
            chunks = split_file(file_path, num_chunks)
            # print(chunks)
            function_string = parse_mr("mapper", client_code)
            # print("function_string",type(function_string))
            
            for i in range(mappers):
                print(i)
                # print("TASKS\n",tasks)
                tasks[f"map_{i}"] = select_worker()
                print(f"worker selected:", tasks[f"map_{i}"])
                WORKERS[tasks[f"map_{i}"]] = "INPROGRESS"
                resp = worker(function_string, str(chunks[i]), tasks[f"map_{i}"])
                print(resp)
                if (resp.state == "SUCCESS"):
                    WORKERS[tasks[f"map_{i}"]] = "COMPLETED"
                    del tasks[f"map_{i}"]
                else:
                    print("reattempt")
                    resp = worker(function_string, str(chunks[i]), tasks[f"map_{i}"]) #Reattempt work
                    if (resp.state == "SUCCESS"):
                        WORKERS[tasks[f"map_{i}"]] = "COMPLETED"
                        del tasks[f"map_{i}"]
                    # print(resp)
                
            #start reduce tasks
            
            return boss_pb2.BossResponse(state="SUCCESS", locations=[])
        except Exception as e:
            print({e})
            return boss_pb2.BossResponse(state="FAILURE", locations=[])
    
def serve():
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=1))
    boss_pb2_grpc.add_GenerateJobServicer_to_server(GenerateJobServicer(), server)
    server.add_insecure_port("[::]:50052")
    server.start()
    server.wait_for_termination()
    
if __name__ == '__main__':
    serve()


    

    
