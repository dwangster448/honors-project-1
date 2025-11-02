import sys
import mr_messages_pb2
import base64
import pyarrow as pa
import pyarrow.parquet as pq

def reducer():
    """
    Reads Base64-encoded, tab-separated Key and Value protobuf messages from stdin.
    Aggregates the counts for identical keys and produces MapReduce output
    in Parquet format to stdout.
    """
    aggregated_data = [] # List to store dictionaries of {'word': ..., 'count': ...}
    current_word = None
    current_count = 0
    
    for line in sys.stdin: # Read text lines from stdin
        try:
            # Split the line into Base64-encoded key and value strings
            b64_key_str, b64_value_str = line.strip().split('\t', 1)

            # Base64 decode and parse the Key protobuf
            serialized_key = base64.b64decode(b64_key_str)
            key_obj = mr_messages_pb2.Key()
            key_obj.ParseFromString(serialized_key)
            
            # Base64 decode and parse the Value protobuf
            serialized_value = base64.b64decode(b64_value_str)
            value_obj = mr_messages_pb2.Value()
            value_obj.ParseFromString(serialized_value)
            
            # --- Aggregation Logic ---
            # Hadoop Streaming sorts by key, so all identical keys come consecutively.
            if current_word is not None and current_word != key_obj.word:
                # Append previous word's count to aggregated data if the key has changed
                aggregated_data.append({'word': current_word, 'count': current_count})
                current_count = 0 # Reset count for the new key

            current_word = key_obj.word
            current_count += value_obj.count

        except ValueError: # Handle cases where split() fails or b64decode fails
            sys.stderr.write(f"Reducer parsing error: Malformed line '{line.strip()}'. Skipping.\n")
            continue
        except Exception as e:
            sys.stderr.write(f"Reducer processing error: {e}. Line: '{line.strip()}'. Skipping.\n")
            continue

    # Append the count for the last word processed
    if current_word is not None:
        aggregated_data.append({'word': current_word, 'count': current_count})

    # Convert aggregated data to PyArrow Table and write to Parquet
    if aggregated_data:
        # Define schema for the Parquet file
        schema = pa.schema([
            pa.field('word', pa.string()),
            pa.field('count', pa.int32())
        ])
        
        # Create a PyArrow Table from the list of dictionaries
        table = pa.Table.from_pylist(aggregated_data, schema=schema)
        
        # Write the table to stdout.buffer as a Parquet file.
        # Hadoop Streaming will capture this binary output and write it to the HDFS output file.
        pq.write_table(table, sys.stdout.buffer)

if __name__ == "__main__":
    reducer()
