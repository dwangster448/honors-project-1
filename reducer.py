import sys
import mr_messages_pb2
from itertools import islice

def reducer():
    """
    Reads interleaved, sorted, and grouped Key/Value protobuf messages from stdin.
    Aggregates the counts for identical keys and prints the final word count.
    """
    current_word = None
    current_count = 0
    
    # Use sys.stdin.buffer to read the raw bytes.
    # The mapper sends Key\nValue\nKey\nValue\n...
    line_iter = sys.stdin.buffer

    # We read one line (the Key) and then immediately read the next line (the Value)
    while True:
        try:
            # Read and process the Key message
            key_line = next(line_iter)
            serialized_key = key_line.strip()
            if not serialized_key:
                continue

            key_obj = mr_messages_pb2.Key()
            key_obj.ParseFromString(serialized_key)
            
            # Read and process the corresponding Value message
            value_line = next(line_iter)
            serialized_value = value_line.strip()
            
            value_obj = mr_messages_pb2.Value()
            value_obj.ParseFromString(serialized_value)
            
            # --- Aggregation Logic ---
            if current_word is not None and current_word != key_obj.word:
                # Output previous word's count if the key has changed
                sys.stdout.write(f"{current_word}\t{current_count}\n")
                current_count = 0 # Reset count for the new key

            current_word = key_obj.word
            current_count += value_obj.count

        except StopIteration:
            # End of stream reached
            break
        except Exception as e:
            # Handle parsing errors or unexpected stream termination gracefully
            sys.stderr.write(f"Reducer parsing error for message. Skipping. Details: {e}\n")
            continue

    # Output the count for the last word processed
    if current_word is not None:
        sys.stdout.write(f"{current_word}\t{current_count}\n")

if __name__ == "__main__":
    reducer()
