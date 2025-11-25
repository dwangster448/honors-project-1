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
import threading

import pyarrow as pa
import pyarrow.fs as fs

hdfs = pa.fs.HadoopFileSystem("nn", 9000)

STATE = {"IDLE","INPROGRESS","COMPLETED"}

class WorkerManager:
    def __init__(self):
        self.workers = {"worker-1": "IDLE", "worker-2": "IDLE", 
                       "worker-3": "IDLE", "worker-4": "IDLE"}
        self.lock = threading.Lock()
        self.worker_channels = {}  
    
    def select_worker(self) -> str:
        with self.lock:
            for worker, state in self.workers.items():
                if state == "IDLE" or state == "COMPLETED":
                    self.workers[worker] = "INPROGRESS"
                    return worker
            return None
    
    def release_worker(self, worker: str):
        with self.lock:
            if worker in self.workers:
                self.workers[worker] = "IDLE"
    
    def mark_worker_completed(self, worker: str):
        with self.lock:
            if worker in self.workers:
                self.workers[worker] = "COMPLETED"
    
    def get_channel(self, worker: str):
        if worker not in self.worker_channels:
            # In production, use the actual worker address
            # channel = grpc.insecure_channel(f"{worker}:50051")
            channel = grpc.insecure_channel("localhost:50051")
            self.worker_channels[worker] = channel
        return self.worker_channels[worker]

worker_manager = WorkerManager()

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

def worker(task: str, code: str, content, worker: str, output_path=None):   
    try: 
        channel = grpc.insecure_channel(f"{worker}:50051")
        stub = mr_messages_pb2_grpc.GenerateWorkStub(channel)
        if "map" in task:
            print("task:", task, "content:", content, "worker:", worker)
            print("sending request")
            request = mr_messages_pb2.Code(code=code, file=content)
            resp = stub.GenerateMap(request) 
            worker_manager.mark_worker_completed(worker)
            return (task, worker, resp)
        else:
            print(f"start work on {task}")
            partition_id, nodes = content.popitem() 
            print(partition_id, nodes)
            print("output_path:", output_path, type(output_path))
            request = mr_messages_pb2.ReduceRequest(code=code, nodes=nodes, partition=partition_id, output=output_path)
            resp = stub.GenerateReduce(request)
            print(f"resp from {task}:", resp)
            worker_manager.mark_worker_completed(worker)
            return (task, worker, resp)
    
    except grpc.RpcError as e:
        print(f"gRPC error for task {task} on worker {worker}: {e}")
        worker_manager.release_worker(worker)
        return task, worker, None
    except Exception as e:
        print(f"Unexpected error for task {task}: {e}")
        worker_manager.release_worker(worker)
        return task, worker, None
    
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

select_lock = threading.Lock()

def select_worker(): 
    with select_lock():
        for worker, state in WORKERS.items():
            if state == "IDLE" or state == "COMPLETED":
                WORKERS[worker] = "INPROGRESS"
                return worker
        return "None"
        
class GenerateJobServicer(boss_pb2_grpc.GenerateJobServicer):
    def BossRequest(self, request, context):
        client_code = request.code
        file_path = request.input
        output_directory_path = request.output
        mappers, num_chunks, reducers = 4, 4, 2
        
        try:
            threads = []
            partitions = {}
            tasks = {}
            
            chunks = split_file(file_path, num_chunks)
            function_string = parse_mr("mapper", client_code)
            successful_tasks = []
            failed_tasks = []
            
            future_to_task = {}
            with futures.ThreadPoolExecutor(max_workers=mappers) as executor:
                for i in range(mappers):
                    print(i)
                    worker_id = worker_manager.select_worker()
                    if not worker_id:
                        print(f"No available workers for task map_{i}")
                        failed_tasks.append(f"map_{i}")
                        continue
                    task_id = f"map_{i}"
                    tasks[f"map_{i}"] = worker_id
                    print(f"worker selected:", worker_id)
                    
                    future = executor.submit(worker, task_id, function_string, str(chunks[i]), worker_id)
                    future_to_task[future] = (task_id, worker_id)
            
            with futures.ThreadPoolExecutor(max_workers=4) as result_executor:
                for future in futures.as_completed(future_to_task):
                    try:
                        task_id, worker_id, result = future.result()
                        if result and result.state == "SUCCESS":
                            successful_tasks.append(task_id)
                            for partition_id in getattr(result, 'locations', []):
                                if partition_id not in partitions:
                                    partitions[partition_id] = [worker_id]
                                elif worker_id not in partitions[partition_id]:
                                    partitions[partition_id].append(str(worker_id))
                        else:
                            failed_tasks.append(task_id)
                            worker_manager.release_worker(worker_id)  # Release on failure
                        
                    except Exception as e:
                        print(f"Error processing task result: {e}")
                        task_id, worker_id = future_to_task[future]
                        failed_tasks.append(task_id)
                        worker_manager.release_worker(worker_id)
            
            print("success:", len(successful_tasks))
            print("failures:", len(failed_tasks))
            print(partitions)
            #start reduce tasks
            reduce_string = parse_mr("reducer", client_code)
            task_id = f"reduce_1"
            print('calling reducer_1')
            
            reduce_successful_tasks = []
            reduce_failed_tasks = []
            output_path = []
            
            with futures.ThreadPoolExecutor(max_workers=4) as executor:
                future_to_task = {}
                
                for i, partition_key in enumerate(partitions.keys()):
                    print(f"Processing partition {partition_key}")
                    worker_id = worker_manager.select_worker()
                    if not worker_id:
                        print(f"No available workers for task reduce_{i}")
                        reduce_failed_tasks.append(f"reduce_{i}")
                        continue
                    
                    task_id = f"reduce_{i}"
                    tasks[f"reduce_{i}"] = worker_id
                    print(f"worker selected:", worker_id)
                    print("output_directory_path:", output_directory_path)
                    
                    future = executor.submit(worker, task_id, reduce_string, {partition_key: partitions[partition_key]}, worker_id, output_directory_path)
                    future_to_task[future] = task_id
                
                for future in futures.as_completed(future_to_task):
                    try:
                        task_id, worker_id, result = future.result()
                        if result and result.state == "SUCCESS":
                            reduce_successful_tasks.append((task_id))
                            location = getattr(result, 'location', [])
                            if location not in output_path:
                                output_path.append(location)
                        else:
                            reduce_failed_tasks.append((task_id))
                    
                    except Exception as e:
                        print(f"Error processing task result: {e}")
                        reduce_failed_tasks.append(future_to_task[future])
                            
            print("reduce success:",len(reduce_successful_tasks))
            print("reduce failures:",len(reduce_failed_tasks))
            print("final_paths:\n",output_path)
            
            return boss_pb2.BossResponse(state="SUCCESS", locations=output_path)
        except grpc.RpcError as e:
            print(f"gRPC error for task: {e}")
            return boss_pb2.BossResponse(state="FAILURE", locations=[])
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


    

    
