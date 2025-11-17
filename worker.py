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
            print(functions['mapper'](file))
        except Exception as e:
            print({e})
            return mr_messages_pb2.Location(state="FAILURE", locations=[])
        
        return mr_messages_pb2.Location(state="SUCCESS", locations=[])

def serve():
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=1))
    mr_messages_pb2_grpc.add_GenerateWorkServicer_to_server(GenerateWorkServicer(), server)
    server.add_insecure_port("[::]:50051")
    server.start()
    server.wait_for_termination()
    
if __name__ == '__main__':
    serve()