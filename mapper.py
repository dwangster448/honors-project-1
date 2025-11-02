import sys
import mr_messages_pb2

def mapper():
    for line in sys.stdin:
        # Normalize and split the line into words
        words = line.strip().lower().split()
        for word in words:
            if word:  # Ensure the word is not empty
                key = mr_messages_pb2.Key(word=word)
                value = mr_messages_pb2.Value(count=1)
                # Serialize to bytes and print, followed by a newline
                # This makes each serialized protobuf message a separate line
                sys.stdout.buffer.write(key.SerializeToString() + b'\n')
                sys.stdout.buffer.write(value.SerializeToString() + b'\n')

if __name__ == "__main__":
    mapper()
