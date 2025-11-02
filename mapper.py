import sys
import mr_messages_pb2

def mapper():
    """
    Reads text lines from stdin, splits them into words, and writes
    serialized Key and Value protobuf messages to stdout, separated by newlines.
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
                    
                    # Write serialized Key and Value, each followed by a newline byte
                    sys.stdout.buffer.write(key.SerializeToString() + b'\n')
                    sys.stdout.buffer.write(value.SerializeToString() + b'\n')

    except Exception as e:
        sys.stderr.write(f"Mapper Error: {e}\n")

if __name__ == "__main__":
    mapper()
