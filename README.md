# MapReduce Word Count Web App

A dependency-free Python teaching app that counts word frequencies in large text files. It reads the input in chunks, sends chunks to worker processes, combines their counts, and displays the most frequent words with a downloadable CSV result.

## Requirements

- Python 3.9 or newer
- A modern web browser

No third-party Python packages are required.

## Run the app

### With Docker

1. Install and start Docker Desktop.
2. From the project folder, run:

   ```bash
   docker compose up --build
   ```

3. Open [http://127.0.0.1:8000](http://127.0.0.1:8000).
4. Stop the app with `Ctrl+C`, or run `docker compose down` in another terminal.

The Compose service runs the web app in a container and keeps data files and results in the local `data/` folder. The worker pool uses parallel Python processes inside that container.

### Without Docker

1. Open a terminal in the project folder.
2. Start the server:

   ```bash
   python3 app.py
   ```

3. Open [http://127.0.0.1:8000](http://127.0.0.1:8000).
4. Choose a text file and a worker count, then select **Start job**.

To stop the server, press `Ctrl+C` in the terminal where it is running.

## Generate the benchmark dataset

The 500 MB benchmark data is not stored in GitHub. Generate it locally with:

```bash
python3 make_dataset.py
```

This creates `data/wordcount_varied_500mb.txt`, a synthetic dataset with more than 100,000 distinct, pronounceable generated tokens and intentionally uneven word frequencies. It is not an external publication or corpus. The generated data, uploads, and result CSVs are ignored by Git so the repository stays small.

The app also has a button to create a simpler 500 MB sample from the interface.

## Features

- Uploads large files in 4 MB browser requests.
- Reads input incrementally and moves chunk boundaries to whitespace so words are not split.
- Runs Map work in a configurable pool of worker processes.
- Combines counts in the coordinator (Shuffle and Reduce).
- Retries a failed chunk up to two times.
- Shows job progress, top words, a chart, and a downloadable CSV.
- Benchmarks 1, 2, and 4 workers and checks each result against a sequential single-process count.
- Exports the benchmark table as CSV.

## Benchmark notes

The benchmark reads the dataset several times: once for the sequential correctness reference, then once each with 1, 2, and 4 workers. It can take a while on a 500 MB input. Record the measured times from your machine and explain why adding workers may or may not improve performance. Results depend on CPU, disk speed, and system load.

## Architecture

1. **Split:** Read the file in chunks and preserve whole words at boundaries.
2. **Map:** Each worker counts words in its chunk.
3. **Shuffle and Reduce:** The coordinator combines counts for matching words.
4. **Display:** The web page shows progress, frequent words, and downloadable results.

Workers run as local processes on one machine, including when the app runs in Docker; this is a teaching implementation, not a multi-container Hadoop cluster.
