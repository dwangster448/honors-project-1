import sys
import mr_messages_pb2

def reducer():
    current_word = None
    current_count = 0
    
    # Stores keys and values read from stdin until a new key or EOF
    # This assumes keys and values are interleaved and sorted by key in the shuffle phase
    # For a real streaming reducer, you would group by reading all values for a given key.
    # Here, we'll read key/value pairs from stdin, assuming they are grouped by key
    # (e.g., from a sorting step in a shuffle phase)

    # Simplified approach for streaming: read Key, then Value, then aggregate
    # This structure expects `key_bytes\nvalue_bytes\nkey_bytes\nvalue_bytes\n...`
    
    buffer = b''
    for raw_line in sys.stdin.buffer:
        buffer += raw_line # Read bytes directly

        # A basic delimiter for protobuf messages is often a length prefix or a newline
        # Assuming newlines separate serialized messages from the mapper and shuffler
        parts = buffer.split(b'\n', 1)
        while len(parts) == 2:
            serialized_message = parts[0]
            buffer = parts[1]

            if not serialized_message: # Handle empty lines from split if any
                parts = buffer.split(b'\n', 1)
                continue

            try:
                # Try to parse as Key first
                key_obj = mr_messages_pb2.Key()
                key_obj.ParseFromString(serialized_message)

                if current_word is not None and current_word != key_obj.word:
                    # Output previous word's count
                    sys.stdout.write(f"{current_word}\t{current_count}\n")
                    current_count = 0
                
                current_word = key_obj.word
                
            except Exception:
                # If not a Key, try to parse as Value
                try:
                    value_obj = mr_messages_pb2.Value()
                    value_obj.ParseFromString(serialized_message)
                    if current_word is not None: # Ensure a key was set before a value
                        current_count += value_obj.count
                except Exception as e:
                    # This indicates an issue with the protobuf stream
                    sys.stderr.write(f"Error parsing protobuf message: {e}\n")
            
            parts = buffer.split(b'\n', 1)

    # Output the last word's count
    if current_word is not None:
        sys.stdout.write(f"{current_word}\t{current_count}\n")


if __name__ == "__main__":
    reducer()
