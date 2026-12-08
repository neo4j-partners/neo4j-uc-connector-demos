"""Stage `metadata-grant`: grant CREATE_EXTERNAL_METADATA on the metastore.

run_05_metadata_sync_external_api.py needs this privilege to register external
metadata entries through the External Metadata API.

Reads the principal from the first CLI argument, which the bundle sets from
METADATA_GRANT_PRINCIPAL. When it is empty, the grant goes to the run-scoped
principal returned by current_user().

Usage (from validation/):
    uv run python validate.py stage metadata-grant   # run this stage only
    uv run python validate.py metadata               # part of the metadata job
"""

import sys

from pyspark.sql import SparkSession

spark = SparkSession.builder.getOrCreate()

if len(sys.argv) > 1 and sys.argv[1].strip():
    principal = sys.argv[1].strip()
else:
    principal = spark.sql("SELECT current_user() AS u").collect()[0]["u"]

escaped = principal.replace("`", "``")
spark.sql(f"GRANT CREATE_EXTERNAL_METADATA ON METASTORE TO `{escaped}`")
print(f"Granted CREATE_EXTERNAL_METADATA on metastore to {principal}")
