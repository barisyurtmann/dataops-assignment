import boto3
import pandas as pd
from sqlalchemy import create_engine

# Read from RustFS
s3 = boto3.client(
    "s3",
    endpoint_url="http://rustfs:9000",
    aws_access_key_id="dataops",
    aws_secret_access_key="Ankara06",
)
obj = s3.get_object(Bucket="dataops-bronze", Key="raw/dirty_store_transactions.csv")
df = pd.read_csv(obj["Body"], dtype=str)
print("Raw rows:", len(df))

# Clean
df["STORE_LOCATION"] = df["STORE_LOCATION"].str.replace(r"[^A-Za-z ]", "", regex=True).str.strip()
df["PRODUCT_ID"] = df["PRODUCT_ID"].str.replace(r"\D", "", regex=True)

for col in ["MRP", "CP", "DISCOUNT", "SP"]:
    df[col] = df[col].str.replace("$", "", regex=False).astype(float)

df["Date"] = pd.to_datetime(df["Date"]).dt.date

df = df.dropna()
df = df.drop_duplicates()
df["PRODUCT_ID"] = df["PRODUCT_ID"].astype(int)
print("Clean rows:", len(df))

# Write to PostgreSQL (full load)
engine = create_engine("postgresql+psycopg2://airflow:airflow@postgres:5432/traindb")
df.to_sql("clean_data_transactions", engine, schema="public", if_exists="replace", index=False)
print("Loaded into public.clean_data_transactions")
