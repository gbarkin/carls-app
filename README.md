# carls-app
# Databricks notebook source
# MAGIC %md
# MAGIC # Jira Initiatives Extract
# MAGIC Pulls issues from Jira `/rest/api/2/search` using a bearer PAT.
# MAGIC Default JQL: `project = GLOBAL AND issuetype = Initiative`

# COMMAND ----------

dbutils.widgets.text("jira_base_url", "https://jira.example.com")
dbutils.widgets.text("secret_scope", "jira")
dbutils.widgets.text("secret_key", "pat")
dbutils.widgets.text("jql", "project = GLOBAL AND issuetype = Initiative ORDER BY key ASC")
dbutils.widgets.text("page_size", "100")
dbutils.widgets.text("target_table", "")  # e.g. catalog.schema.jira_initiatives; blank = no write

# COMMAND ----------

import json
import time
import requests
from pyspark.sql import functions as F, types as T

BASE_URL = dbutils.widgets.get("jira_base_url").rstrip("/")
PAT = dbutils.secrets.get(dbutils.widgets.get("secret_scope"), dbutils.widgets.get("secret_key"))
JQL = dbutils.widgets.get("jql")
PAGE_SIZE = int(dbutils.widgets.get("page_size"))
TARGET_TABLE = dbutils.widgets.get("target_table").strip()

FIELDS = [
    "summary", "status", "issuetype", "priority", "assignee", "reporter",
    "created", "updated", "resolutiondate", "labels", "description", "project",
    # add custom fields here, e.g. "customfield_10100"
]

session = requests.Session()
session.headers.update({
    "Authorization": f"Bearer {PAT}",
    "Accept": "application/json",
    "Content-Type": "application/json",
})
# If your Jira uses an internal CA: session.verify = "/dbfs/path/to/ca-bundle.pem"

# COMMAND ----------

def post_with_retry(url, payload, max_attempts=5):
    for attempt in range(max_attempts):
        r = session.post(url, json=payload, timeout=60)
        if r.status_code == 429 or r.status_code >= 500:
            wait = int(r.headers.get("Retry-After", 2 ** attempt))
            time.sleep(wait)
            continue
        r.raise_for_status()
        return r.json()
    r.raise_for_status()


def search_issues(jql, fields, page_size=100):
    url = f"{BASE_URL}/rest/api/2/search"
    start_at, issues = 0, []
    while True:
        data = post_with_retry(url, {
            "jql": jql,
            "startAt": start_at,
            "maxResults": page_size,
            "fields": fields,
        })
        batch = data.get("issues", [])
        issues.extend(batch)
        start_at += len(batch)
        if not batch or start_at >= data.get("total", 0):
            break
    return issues


issues = search_issues(JQL, FIELDS, PAGE_SIZE)
print(f"Retrieved {len(issues)} issues")

# COMMAND ----------

def _get(obj, key="name"):
    return obj.get(key) if isinstance(obj, dict) else None


rows = []
for i in issues:
    f = i.get("fields", {})
    status = f.get("status") or {}
    rows.append((
        i.get("id"),
        i.get("key"),
        f.get("summary"),
        _get(status),
        _get(status.get("statusCategory")),
        _get(f.get("issuetype")),
        _get(f.get("priority")),
        _get(f.get("assignee"), "displayName"),
        _get(f.get("reporter"), "displayName"),
        f.get("created"),
        f.get("updated"),
        f.get("resolutiondate"),
        f.get("labels") or [],
        f.get("description"),
        _get(f.get("project"), "key"),
        json.dumps(i),
    ))

schema = T.StructType([
    T.StructField("id", T.StringType()),
    T.StructField("key", T.StringType()),
    T.StructField("summary", T.StringType()),
    T.StructField("status", T.StringType()),
    T.StructField("status_category", T.StringType()),
    T.StructField("issuetype", T.StringType()),
    T.StructField("priority", T.StringType()),
    T.StructField("assignee", T.StringType()),
    T.StructField("reporter", T.StringType()),
    T.StructField("created_raw", T.StringType()),
    T.StructField("updated_raw", T.StringType()),
    T.StructField("resolved_raw", T.StringType()),
    T.StructField("labels", T.ArrayType(T.StringType())),
    T.StructField("description", T.StringType()),
    T.StructField("project_key", T.StringType()),
    T.StructField("raw_json", T.StringType()),
])

TS_FMT = "yyyy-MM-dd'T'HH:mm:ss.SSSZ"  # Jira format: 2024-01-15T10:30:00.000-0500

df = (
    spark.createDataFrame(rows, schema)
    .withColumn("created", F.to_timestamp("created_raw", TS_FMT))
    .withColumn("updated", F.to_timestamp("updated_raw", TS_FMT))
    .withColumn("resolved", F.to_timestamp("resolved_raw", TS_FMT))
    .drop("created_raw", "updated_raw", "resolved_raw")
    .withColumn("_extracted_at", F.current_timestamp())
)

display(df)

# COMMAND ----------

if TARGET_TABLE:
    df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(TARGET_TABLE)
    print(f"Wrote {df.count()} rows to {TARGET_TABLE}")
