# API Full vs Incremental Loading Ingestion

A hands-on Databricks project that ingests a paginated REST API (**FreeAPI `randomusers`**) into a **Delta table** using two load strategies:

- **Full refresh**: pull everything and overwrite the table.
- **Incremental**: use a **watermark** to keep only new records, then `MERGE` on the key.

The notebook also simulates data arriving over three "days", so incremental loads have something to find even though the API data is static.

---

## Contents

| Path | Description |
|---|---|
| `notebooks/freeapi_databricks_full_vs_incremental.ipynb` | The Databricks notebook (fetch, flatten, watermark, load, validate, exercises) |
| `docs/flowcharts.md` | Mermaid flowcharts: setup journey, pipeline, pagination loop |
| `README.md` | This file |

---

## Flowchart: how we built this, end to end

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

## Flowchart: the ingestion pipeline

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

More diagrams (including the pagination loop) are in [`docs/flowcharts.md`](docs/flowcharts.md).

---

## Steps performed

### Step 1: Background, Debug vs Publish in Azure Data Factory
Before building the ingestion, we clarified how ADF behaves, because the same REST source can be used from ADF.

- **Debug** runs the pipeline from the authoring canvas using unpublished changes. It needs no trigger.
- **Publish** deploys changes to the Data Factory service. Triggers only run the published version.
- **Debug writes are real.** It runs against real linked services, so sinks are actually written. Test against dev or staging targets, or limit rows.

### Step 2: Pick the source API
We used the FreeAPI **Users** endpoint (no key needed). In the FreeAPI "Send" panel the URL is split into two parts:

- Fixed prefix: `/api/v1`
- Path: `/public/randomusers`

The response is wrapped like this, and the records are nested twice:

```json
{
  "statusCode": 200,
  "data": { "data": [ { "id": 1, "...": "..." } ], "page": 1, "nextPage": true },
  "message": "...",
  "success": true
}
```

### Step 3: Build a valid URL
A working URL needs scheme, host, and path:

```
https://<host>/api/v1/public/randomusers
```

For ADF's REST linked service, use **Base URL** `https://<host>/api/v1` and a dataset **Relative URL** `public/randomusers` (no leading slash).

### Step 4: Import the notebook into Databricks
Three ways, pick one:

1. **UI import:** Workspace, open a folder, menu, **Import**, drop the `.ipynb` file.
2. **CLI:** `databricks workspace import ./notebooks/freeapi_databricks_full_vs_incremental.ipynb /Users/<you>/freeapi_databricks_full_vs_incremental --format JUPYTER --language PYTHON`
3. **Git folder (recommended):** push this repo to GitHub, then Workspace, **Create, Git folder**, paste the repo URL.

### Step 5: Run the config and peek cell, then debug the errors we hit

| Symptom | Cause | Fix |
|---|---|---|
| `ConnectionError ... [Errno 111] Connection refused` on `api.freeapi.app` | The lab's compute could not reach that host | Ran a connectivity test (below) |
| `pypi.org` and `httpbin.org` returned 200 but `api.freeapi.app` failed | Network was fine, only that host was unreachable | Switched `BASE_URL` to a reachable FreeAPI host |
| `Status: 200` then `JSONDecodeError: Expecting value` | `BASE_URL` stopped at `/api/v1`, so the response was not JSON | Add the endpoint path `/public/randomusers` |

Connectivity test used:

```python
import requests
for u in ["https://api.freeapi.app", "https://pypi.org", "https://httpbin.org/get"]:
    try:
        print(u, requests.get(u, timeout=10).status_code)
    except Exception as e:
        print(u, "FAILED:", type(e).__name__)
```

Safer peek cell (never crashes on non-JSON):

```python
r = requests.get(BASE_URL, params={"page": 1, "limit": 2}, timeout=30)
print("Status:", r.status_code)
print("Content-Type:", r.headers.get("Content-Type"))
print(r.text[:500])
if "json" in r.headers.get("Content-Type", ""):
    print(json.dumps(r.json(), indent=2)[:1800])
```

### Step 6: Understand the pagination loop
```python
payload = resp.json()["data"]        # pagination object
batch   = payload.get("data", [])    # list of records on this page
results.extend(batch)                # flat list (append would nest lists)
if not payload.get("nextPage"): break
page += 1
```
Worked example with 5 users and `limit=2`: page 1 returns 2, page 2 returns 2, page 3 returns 1 and `nextPage` is `false`, so the loop stops with 5 records.

### Step 7: Understand `simulate_source_as_of`
The API data never changes, so this function fakes growth:

| Day | Share of data visible |
|---|---|
| 1 | 60% (oldest) |
| 2 | 85% |
| 3 | 100% |

```python
ordered[: int(len(ordered) * fractions[day])]
```
Records are sorted by `registered_date`, then the first N are kept, so each day is the previous day plus newer rows.

### Step 8: Run the pipeline
In the "Run the pipeline" cell, set two switches:

```python
RUN_MODE      = "full"   # "full" or "incremental"
SIMULATED_DAY = 1        # 1, 2 or 3
```

Suggested sequence:

1. `full`, Day 1: table has about 60% of rows. Watermark is set.
2. `incremental`, Day 2: only new rows are merged, about 85% total.
3. `incremental`, Day 2 again: 0 new rows (idempotent).
4. `incremental`, Day 3: reaches 100%.

### Step 9: Validate
- Row count and duplicate `id` count
- Oldest and newest `registered_date`
- Watermark table contents
- `DESCRIBE HISTORY` shows `WRITE` for full loads and `MERGE` for incremental loads

### Step 10: Practice exercises (in the notebook)
- **B:** corrupt an old row, then show incremental does not repair it but full does.
- **C:** run full on Day 1 after Day 3 and see the watermark reset.
- **D:** add a new column (`loyalty_tier`) and watch `autoMerge` extend the schema.

---

## Full vs incremental at a glance

| | Full refresh | Incremental |
|---|---|---|
| Fetch | everything | everything (FreeAPI has no server-side filter) |
| Write | `overwrite` + `overwriteSchema` | `MERGE` on `id` |
| Watermark | overwritten | advanced |
| Catches edits to old records | Yes | No |
| Cost on large data | High | Low |
| Use when | first run, schema change, repair | everyday loads |

---

## Configuration to check before running

Edit the first code cell:

```python
BASE_URL = "https://<reachable-host>/api/v1/public/randomusers"
CATALOG, SCHEMA, TABLE = "<your_catalog>", "<your_schema>", "freeapi_users"
KEY_COL          = "id"
WATERMARK_COLUMN = "registered_date"   # confirm the real field name in the peek output
```

Notes:
- `api.freeapi.app` was blocked from the Vocareum lab compute. If you hit the same error, use whichever FreeAPI host works for you (find it in browser DevTools, Network tab, Request URL).
- Your catalog name will differ per workspace (for example a `labuser...` catalog in a lab).
- If `WATERMARK_COLUMN` is nested in the response, the flattened name uses underscores (for example `registered_date`).

## Requirements
- Databricks workspace with Unity Catalog and a cluster or serverless compute
- Python libraries used: `requests` (preinstalled), PySpark, `delta` (preinstalled on Databricks)

## Push this project to GitHub

```bash
cd api-full-vs-incremental-loading-ingestion
git init
git add .
git commit -m "Add API full vs incremental loading ingestion project"
git branch -M main
git remote add origin https://github.com/<your-username>/api-full-vs-incremental-loading-ingestion.git
git push -u origin main
```
