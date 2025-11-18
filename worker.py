import grpc
from concurrent import futures
import mr_messages_pb2
import mr_messages_pb2_grpc
import string

class GenerateWorkServicer(mr_messages_pb2_grpc.GenerateWorkServicer):
    def GenerateMap(self, request, context):
        code = request.code
        file = request.file
        
        print("RECEIVED")
        print(code)
        print(file)
        
        num_reducers = 2
        locations = []
        
        functions = {}
        exec(code, globals(), functions) #globals() provide namespace (mapping of (ex; variable, function, class) names to objects (imports)
        mapper = functions['mapper']
        try:
            # word_counts = []
            # words = file.lower().split()
            # print(len(words))
            # for index, word in enumurate(words):
            #     cleaned_word = word.strip(string.punctuation)
            #     if cleaned_word:
                    # print(cleaned_word)
                    # word_list.append((cleaned_word, 1))        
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
                # with open(local_filename, 'a') as f: ####
                #     for word, count in writable: ####
                #         f.write(f"{word}\t{count}\n") ####
                # #if a partition has values within it add it to locations such that locations = [0, 1, ...]
                if partition_id not in locations:
                    locations.append(int(partition_id))
            
        except Exception as e:
            print({e})
            return mr_messages_pb2.Location(state="FAILURE", locations=[])
        print("locations:\n",locations)
        return mr_messages_pb2.Location(state="SUCCESS", locations=locations)
    def GenerateReduce(self, request, context):
        code = request.code
        nodes = request.nodes
        partition_id = request.partition
        
        print("RECEIVED")
        print(code)
        print(nodes)
        print(partition_id)
        
        functions = {}
        exec(code, globals(), functions) #globals() provide namespace (mapping of (ex; variable, function, class) names to objects (imports)
        reducer = functions['reducer']
        
        return mr_messages_pb2.Location(state="SUCCESS", locations=[])
        
def serve():
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=1))
    mr_messages_pb2_grpc.add_GenerateWorkServicer_to_server(GenerateWorkServicer(), server)
    server.add_insecure_port("[::]:50051")
    server.start()
    server.wait_for_termination()
    
if __name__ == '__main__':
    serve()