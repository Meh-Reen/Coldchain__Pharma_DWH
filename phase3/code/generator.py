"""Plays the sensor CSV as a live stream: each run drops the next N rows (oldest first) into landing/."""
import sys, time, pathlib, duckdb

ROOT = pathlib.Path(__file__).parent
rows = int(sys.argv[1]) if len(sys.argv) > 1 else 5000
state = ROOT / "generator.offset"
start = int(state.read_text()) if state.exists() else 0

(ROOT / "landing").mkdir(exist_ok=True)
tmp = ROOT / "landing" / f"iot_{time.time_ns()}.tmp"
src = ROOT / "data" / "07_iot_streaming_data.csv"
n = duckdb.connect().execute(f"""COPY (SELECT * FROM read_csv('{src}', all_varchar=true)
    ORDER BY EventTimestampUTC, SensorReadingID LIMIT {rows} OFFSET {start})
    TO '{tmp}' (HEADER)""").fetchone()[0]
if n:
    tmp.rename(tmp.with_suffix(".csv"))   # the pipeline only sees finished files
    state.write_text(str(start + n))
else:
    tmp.unlink()
print(f"sent {n} rows, {start + n} in total")
