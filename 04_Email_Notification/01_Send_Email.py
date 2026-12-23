# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
dbutils.widgets.text("run_id", "")
job_run_id = dbutils.widgets.get("run_id")

if not job_run_id:
    raise ValueError("job_run_id is required")

print("Job Run ID:", job_run_id)

# COMMAND ----------

# DBTITLE 1,Extract pipeline run audit details (fixed alias syntax)
audit_df = spark.sql(f"""
SELECT
    p.table_id AS Table_ID,
    t.table_name AS Table_Name,
    p.layer AS Layer,
    p.start_time AS Start_Time,
    p.end_time AS End_Time,
    p.status AS Status,
    p.number_of_records AS Number_Of_Records,
    p.error_message AS Error_Message
FROM banking.metadata.pipeline_runs p
LEFT JOIN banking.metadata.tables t
    ON p.table_id = t.table_id
WHERE p.run_id = {job_run_id}
ORDER BY p.table_id
""")

display(audit_df)

# COMMAND ----------

from pyspark.sql.functions import col

total = audit_df.count()
failed = audit_df.filter(col("status") != "SUCCESS").count()

if failed > 0:
    overall_status = "FAILED"
else:
    overall_status = "SUCCESS"

print("Total Tables:", total)
print("Failed Tables:", failed)
print("Overall Status:", overall_status)

# COMMAND ----------

pdf = audit_df.toPandas()

html_table = pdf.to_html(
    index=False,
    border=1,
    justify="center",
    classes="table table-striped"
)

print(html_table)

# COMMAND ----------

body = f"""
<html>
<body>

<p><b>This is an auto-generated email. Please do not reply.</b></p>

<p>
End-to-end run for <b>Source → Bronze → Silver → Gold</b> layers has completed.
Below is the execution summary:
</p>

<br>

{html_table}

<br>

<p>
For any queries please reach out to:
<b>databeli13@gmail.com</b>
</p>

<br>

<p>
Thanks<br>
<b>Banking Support Team</b>
</p>

</body>
</html>
"""

print(body)

# COMMAND ----------

subject = f"NeoBank | {overall_status} | End to End Run"

print(subject)

# COMMAND ----------

gmail_api_key = dbutils.secrets.get(
            scope="banking-scope",
            key="gmail_api_key"
        )

# COMMAND ----------

import base64
import json
import requests
from email.mime.text import MIMEText
from email.mime.multipart import MIMEMultipart

# Gmail API (OAuth2) credentials from secret scope
EMAIL = "khansujat24@gmail.com"
CLIENT_ID = dbutils.secrets.get("banking-scope", "gmail_api_key")
CLIENT_SECRET = dbutils.secrets.get("banking-scope", "gmail_client_secret")
REFRESH_TOKEN = dbutils.secrets.get("banking-scope", "gmail_refresh_token")

# Receiver
to_email = "khansujat24@gmail.com"

# Create message
msg = MIMEMultipart()
msg["From"] = EMAIL
msg["To"] = to_email
msg["Subject"] = subject
msg.attach(MIMEText(body, "html"))

raw_message = base64.urlsafe_b64encode(msg.as_bytes()).decode("utf-8")

try:
    # Exchange refresh token for a short-lived access token (HTTPS, port 443)
    token_resp = requests.post(
        "https://oauth2.googleapis.com/token",
        data={
            "client_id": CLIENT_ID,
            "client_secret": CLIENT_SECRET,
            "refresh_token": REFRESH_TOKEN,
            "grant_type": "refresh_token",
        },
        timeout=30,
    )
    token_resp.raise_for_status()
    access_token = token_resp.json()["access_token"]

    # Send via Gmail API
    send_resp = requests.post(
        "https://gmail.googleapis.com/gmail/v1/users/me/messages/send",
        headers={
            "Authorization": f"Bearer {access_token}",
            "Content-Type": "application/json",
        },
        data=json.dumps({"raw": raw_message}),
        timeout=30,
    )

    if send_resp.status_code == 200:
        print("✅ Email sent successfully! Message ID:", send_resp.json().get("id"))
    else:
        print("❌ Gmail API error:", send_resp.status_code, send_resp.text)

except Exception as e:
    print("❌ Error sending email:", e)
