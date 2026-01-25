# zniffy
Change detector initially for s3 that can process the new files and or send a signal to consuming systems.
This might turn out to be an airflow-aip-93 

![ChatGPT Image Jan 15, 2026, 11_12_56 PM](https://github.com/user-attachments/assets/2ad34d51-ebd2-42e4-b9cf-88bddcd97fcb)

# Zniffy

Change detector for S3 as a standalone:

- Tracks **new files** and **persists which files have been consumed**
- Executes **user-customizable processing code (UDF)**
- Supports **data splitting and parallel processing per file type**

## Tracking Method
- **Single strategy:** track last active partition per prefix.
- No “done” files required.
- On each scan:
  1. Identify the **last active partition** from previous scans.
  2. List any **new partitions** discovered in the current scan.
  3. Scan both the **last active** and **all new partitions** to ensure all files are registered.

## Configuration Example
[tracking]  
prefix = "bucket:/source-companys/company-a"  
partition_pattern = "/int/int/int/int_inc_continuous"  

A variant not supported is : int_inc_non_continuous
That would require an extra listing of s3

## Example S3 Listing

- source-companys/company-a/2025/01/01/1/file1.csv  
- source-companys/company-a/2025/01/01/1/file2.csv  
- source-companys/company-a/2025/01/01/1/file3.csv  

- source-companys/company-a/2025/01/01/2/file1.csv  
- source-companys/company-a/2025/01/01/2/file2.csv  

- source-companys/company-a/2025/01/02/1/file1.csv  
- source-companys/company-a/2025/01/02/1/file2.csv  
- source-companys/company-a/2025/01/02/1/file3.csv  

- source-companys/company-a/2025/01/02/2/file1.csv  
- source-companys/company-a/2025/01/02/2/file2.csv  

## Architecture
- Partition comparison should respect **numeric ordering**.
- Zniffy-core stores **last active partition per prefix** for efficient incremental scans.
- Ensures all files are discovered without extra marker files.

```mermaid
flowchart LR
    Z[ZnippyRoot]
    FS[FileOperations]
    TS[TrackingStrategy]
    LC[LogicChunking]
    ST[TrackerState]

    Z -->|owns| FS
    Z -->|owns many| TS

    TS -->|optional| LC
    TS -->|restore / checkpoint| ST

    FS -->|read_file / read_range| DATA[(Bytes)]
    LC -->|adjust_end| DATA

    ST -->|contains / insert / remove| KV[(Key-Value Store)]
