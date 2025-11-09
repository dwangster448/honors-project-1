import argparse
import os
import pandas as pd
import matplotlib.pyplot as plt
import numpy as np

def load_and_compare_results(combined_file, separated_file, output_filename=None):
    """Loads saved CSV results and generates comparison plots."""
    
    # Create plots directory
    plots_dir = "performance_plots"
    os.makedirs(plots_dir, exist_ok=True)
    
    try:
        # Load the data
        print(f"Loading combined results from: {combined_file}")
        combined_df = pd.read_csv(combined_file)
        
        print(f"Loading separated results from: {separated_file}")
        separated_df = pd.read_csv(separated_file)
        
    except FileNotFoundError as e:
        print(f"Error: Could not find file - {e}")
        return
    except Exception as e:
        print(f"Error loading CSV files: {e}")
        return
    
    # Extract map and reduce tasks from filename or use defaults
    map_tasks = 4  # Default, you can extract from filename if needed
    reduce_tasks = 2  # Default
    
    # Try to extract tasks from filename
    try:
        if "M4" in combined_file and "R2" in combined_file:
            map_tasks = 4
            reduce_tasks = 2
        # Add more patterns as needed
    except:
        pass
    
    print(f"\nLoaded data for Map Tasks: {map_tasks}, Reduce Tasks: {reduce_tasks}")
    
    # Process combined data
    if 'architecture' in combined_df.columns:
        # New format with architecture column
        combined_data = combined_df[combined_df['architecture'] == 'combined']
        combined_sizes = combined_data['input_size_mb'].tolist()
        combined_times = combined_data['execution_time_seconds'].tolist()
    else:
        # Old format without architecture column
        combined_sizes = combined_df['input_size_mb'].tolist()
        combined_times = combined_df['execution_time_seconds'].tolist()
    
    # Process separated data
    if 'architecture' in separated_df.columns:
        # New format with architecture column
        separated_data = separated_df[separated_df['architecture'] == 'separated']
        separated_sizes = separated_data['input_size_mb'].tolist()
        separated_times = separated_data['execution_time_seconds'].tolist()
    else:
        # Old format without architecture column
        separated_sizes = separated_df['input_size_mb'].tolist()
        separated_times = separated_df['execution_time_seconds'].tolist()
    
    # Generate output filename
    if output_filename:
        plot_filename = f"{output_filename}.png"
        csv_filename = f"{output_filename}.csv"
    else:
        plot_filename = f"comparison_from_files_M{map_tasks}_R{reduce_tasks}.png"
        csv_filename = f"comparison_from_files_data_M{map_tasks}_R{reduce_tasks}.csv"
    
    plot_filepath = os.path.join(plots_dir, plot_filename)
    csv_filepath = os.path.join(plots_dir, csv_filename)
    
    # Create comparison plot
    plt.figure(figsize=(12, 8))
    
    # Plot both architectures
    plt.plot(combined_sizes, combined_times, marker='o', linestyle='-', color='blue', 
             linewidth=2, label='Combined Architecture', markersize=8)
    plt.plot(separated_sizes, separated_times, marker='s', linestyle='--', color='red', 
             linewidth=2, label='Separated Architecture', markersize=8)
    
    plt.title(f'MapReduce Architecture Comparison (Time vs. Input Size)\nTasks: M={map_tasks}, R={reduce_tasks}', fontsize=14)
    plt.xlabel('Input Data Size (MB)', fontsize=12)
    plt.ylabel('Execution Time (Seconds)', fontsize=12)
    plt.grid(True, linestyle='--', alpha=0.6)
    plt.legend(fontsize=12)
    
    # Dynamic axis scaling
    all_sizes = combined_sizes + separated_sizes
    all_times = combined_times + separated_times
    
    if all_sizes:
        plt.xticks(sorted(set(all_sizes)))
    
    if all_times:
        max_time = max(all_times)
        plt.ylim(0, max_time * 1.1)
    
    plt.tight_layout()
    
    # Save the plot
    plt.savefig(plot_filepath, dpi=300, bbox_inches='tight')
    print(f"Comparison plot saved as: {plot_filepath}")
    
    # Print performance comparison
    print("\n" + "="*60)
    print("PERFORMANCE COMPARISON SUMMARY")
    print("="*60)
    print("Size (MB) | Combined (s) | Separated (s) | Speedup")
    print("-" * 50)
    
    # Match sizes and calculate speedup
    for i, comb_size in enumerate(combined_sizes):
        # Find matching separated size (with tolerance)
        sep_match = None
        for j, sep_size in enumerate(separated_sizes):
            if abs(sep_size - comb_size) < 0.1:  # Within 0.1 MB
                sep_match = j
                break
        
        if sep_match is not None:
            comb_time = combined_times[i]
            sep_time = separated_times[sep_match]
            speedup = comb_time / sep_time if sep_time > 0 else 0
            speedup_str = f"{speedup:.2f}x" if speedup >= 1 else f"{1/speedup:.2f}x slower"
            print(f"{comb_size:9.1f} | {comb_time:11.2f} | {sep_time:12.2f} | {speedup_str}")
        else:
            print(f"{comb_size:9.1f} | {combined_times[i]:11.2f} | {'N/A':12} | N/A")
    
    print("-" * 50)
    
    # Save combined CSV with both architectures
    comparison_data = []
    for size, time_val in zip(combined_sizes, combined_times):
        comparison_data.append({'architecture': 'combined', 'input_size_mb': size, 'execution_time_seconds': time_val})
    for size, time_val in zip(separated_sizes, separated_times):
        comparison_data.append({'architecture': 'separated', 'input_size_mb': size, 'execution_time_seconds': time_val})
    
    comparison_df = pd.DataFrame(comparison_data)
    comparison_df.to_csv(csv_filepath, index=False)
    print(f"Combined data saved as: {csv_filepath}")
    
    plt.close()
    
    # Calculate overall statistics
    if len(combined_times) == len(separated_times) and len(combined_times) > 0:
        comb_total = sum(combined_times)
        sep_total = sum(separated_times)
        avg_speedup = comb_total / sep_total
        
        print(f"\nOVERALL STATISTICS:")
        print(f"Total Combined Time: {comb_total:.2f} s")
        print(f"Total Separated Time: {sep_total:.2f} s")
        print(f"Average Speedup: {avg_speedup:.2f}x")
        
        if avg_speedup > 1:
            print(f"Separated architecture is {avg_speedup:.2f}x faster on average")
        else:
            print(f"Combined architecture is {1/avg_speedup:.2f}x faster on average")

def main():
    parser = argparse.ArgumentParser(description="Compare saved MapReduce performance results from different architectures.")
    parser.add_argument('--combined-file', required=True, help='CSV file with combined architecture results')
    parser.add_argument('--separated-file', required=True, help='CSV file with separated architecture results')
    parser.add_argument('--output', help='Output filename prefix (without extension)')
    
    args = parser.parse_args()
    
    print("="*70)
    print("MAPREDUCE ARCHITECTURE COMPARISON FROM SAVED DATA")
    print("="*70)
    print(f"Combined results file: {args.combined_file}")
    print(f"Separated results file: {args.separated_file}")
    if args.output:
        print(f"Output prefix: {args.output}")
    print("="*70)
    
    load_and_compare_results(args.combined_file, args.separated_file, args.output)
    
    print("\nCOMPARISON COMPLETE.")

if __name__ == '__main__':
    main()