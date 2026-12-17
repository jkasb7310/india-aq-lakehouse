"""Day 1: first look at the raw CPCB hourly station data."""
import sys
import pandas as pd

RAW = sys.argv[1] if len(sys.argv) > 1 else "data/raw"

df = pd.read_csv(f"{RAW}/station_hour.csv")
stations = pd.read_csv(f"{RAW}/stations.csv")

print("Columns:", list(df.columns))
print(f"Rows: {len(df):,}")
print("Stations with data:", df["StationId"].nunique(), "of", len(stations), "listed")
print("Cities:", stations["City"].nunique())
print("Date range:", df["Datetime"].min(), "to", df["Datetime"].max())

print("\nMissing values per column (%):")
print((df.isna().mean() * 100).round(1).sort_values(ascending=False).to_string())

pollutants = [c for c in df.columns if c not in ("StationId", "Datetime", "AQI_Bucket")]
print("\nSuspicious values per column (negative, or above 1000):")
for c in pollutants:
    neg = (df[c] < 0).sum()
    high = (df[c] > 1000).sum()
    if neg or high:
        print(f"  {c}: {neg:,} negative, {high:,} above 1000")

dupes = df.duplicated(subset=["StationId", "Datetime"]).sum()
print(f"\nDuplicate station-hour rows: {dupes:,}")
