import sys
import mr_messages_pb2
import base64

def mapper():
    """
    Reads text lines from stdin, splits them into words, and writes
    serialized Key and Value protobuf messages, Base64-encoded and
    tab-separated, to stdout for Hadoop Streaming.
    """
    try:
        for line in sys.stdin:
            # Normalize and split the line into words
            words = line.strip().lower().split()
            for word in words:
                # Basic cleanup: remove punctuation or non-alphabetic chars
                cleaned_word = ''.join(filter(str.isalpha, word))
                if cleaned_word:  # Ensure the word is not empty
                    key = mr_messages_pb2.Key(word=cleaned_word)
                    value = mr_messages_pb2.Value(count=1)
                    
                    # Serialize protobufs to bytes
                    serialized_key_bytes = key.SerializeToString()
                    serialized_value_bytes = value.SerializeToString()
                    
                    # Base64 encode the serialized bytes
                    b64_key = base64.b64encode(serialized_key_bytes).decode('utf-8')
                    b64_value = base64.b64encode(serialized_value_bytes).decode('utf-8')
                    
                    # Output Base64-encoded key and value, tab-separated, to stdout
                    sys.stdout.write(f"{b64_key}\t{b64_value}\n")

    except Exception as e:
        sys.stderr.write(f"Mapper Error: {e}\n")

if __name__ == "__main__":
    mapper()
