# Flowcharts

## 1. How we set this project up (end to end)

```mermaid
flowchart TD
    A["Start: learn ADF Debug vs Publish"] --> B["Learn Debug writes to real sinks"]
    B --> C["Choose source: FreeAPI randomusers endpoint"]
    C --> D["Split URL into base URL plus path"]
    D --> E["Import notebook into Databricks"]
    E --> F["Run config + peek cell"]
    F --> G{"Connection OK?"}
    G -- "No: Errno 111 Connection refused" --> H["Run connectivity test: pypi, httpbin, api host"]
    H --> I{"Only api.freeapi.app fails?"}
    I -- Yes --> J["Find a reachable host and set BASE_URL"]
    J --> F
    I -- "No: all fail" --> K["Use Volume upload or mock data"]
    G -- "Yes but JSONDecodeError" --> L["BASE_URL has no endpoint: add path or check Content-Type"]
    L --> F
    G -- "Yes: JSON returned" --> M["Confirm keys: data, nextPage, id, registered_date"]
    M --> N["Understand pagination loop and flatten"]
    N --> O["Understand simulate_source_as_of"]
    O --> P["Run full load, then incremental loads"]
    P --> Q["Validate, practice exercises, push to GitHub"]
```

## 2. The ingestion pipeline (what the notebook does)

```mermaid
flowchart TD
    S["Config: BASE_URL, PAGE_SIZE, table names, KEY_COL, WATERMARK_COLUMN"] --> T["Fetch all pages: page 1..N until nextPage is false"]
    T --> U["Flatten nested JSON: name.first becomes name_first"]
    U --> V["Simulate source as of day 1, 2 or 3"]
    V --> W{"RUN_MODE"}
    W -- full --> X["Use all rows"]
    X --> Y["Overwrite Delta table"]
    Y --> Z["Overwrite watermark table"]
    W -- incremental --> AA["Read last watermark"]
    AA --> AB["Keep rows where registered_date is greater than watermark"]
    AB --> AC["De-duplicate on id and MERGE into Delta table"]
    AC --> AD["Append new max watermark"]
    Z --> AE["Validate: row count, duplicates, DESCRIBE HISTORY"]
    AD --> AE
```

## 3. Pagination loop

```mermaid
flowchart TD
    P1["page = 1, results = empty"] --> P2["GET BASE_URL with page and limit"]
    P2 --> P3["raise_for_status"]
    P3 --> P4["payload = response.json at key data"]
    P4 --> P5["batch = payload data list"]
    P5 --> P6["results.extend batch"]
    P6 --> P7{"nextPage true?"}
    P7 -- No --> P8["Return results"]
    P7 -- Yes --> P9{"max_pages reached?"}
    P9 -- Yes --> P8
    P9 -- No --> P10["page = page + 1"]
    P10 --> P2
```
