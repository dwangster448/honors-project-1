import grpc
import mr_messages_pb2
import mr_messages_pb2_grpc
import inspect
from mr import mapper
import string
import asyncio

file_path = "input.txt"

STATE = {"IDLE","INPROGRESS","COMPLETED"}

def code_string(value):
    x = 10
    y = 20
    result = x + y + value
    #print(f"The sum is: {result}")
    return result

content = "hello world there"

def worker(task: str, content):
    function_string = inspect.getsource(mapper)
    
    channel = grpc.insecure_channel("localhost:50051")
    stub = mr_messages_pb2_grpc.GenerateWorkStub(channel)
    request = mr_messages_pb2.Code(code=function_string, file=content)
    resp = stub.GenerateMap(request) 
    return (resp.state)
    
results = []

for i in range(3):
    result = worker("mapper", content)
    results.append(result)
    
print(results)
# async def assignment():
#     print("Task A starting...")
#     await worker("mapper", content)
#     print("Task A finished.")

# asyncio.run(assignment())
    

    
