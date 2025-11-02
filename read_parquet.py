import pyarrow.parquet as pq
import sys

def read_and_print_parquet(file_path):
    """
    Reads a Parquet file from the specified path and prints its content
    in a human-readable format to standard output.
    """
    try:
        table = pq.read_table(file_path)
        print(f"Contents of Parquet file '{file_path}':")
        print(table.to_pandas().to_string()) # Convert to Pandas DataFrame for clear printing
    except FileNotFoundError:
        sys.stderr.write(f"Error: Parquet file not found at '{file_path}'\n")
        sys.exit(1)
    except Exception as e:
        sys.stderr.write(f"Error reading Parquet file '{file_path}': {e}\n")
        sys.exit(1)

if __name__ == "__main__":
    # Assuming the Parquet file is downloaded to the current directory
    # named 'wordcount_results.parquet'.
    parquet_file_name = "wordcount_results.parquet"
    read_and_print_parquet(parquet_file_name)
