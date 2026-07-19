import dask.dataframe as dd

# Read and concatenate all parquet files in the directory
df = dd.read_parquet('data/2026-07-*/*.parquet')

# Compute the total length
total_rows = df.shape[0].compute()

print(f"Total rows: {total_rows}")
print(df.head())
print(df.tail())
