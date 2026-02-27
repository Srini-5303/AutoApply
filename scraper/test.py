from google.cloud import bigquery

client = bigquery.Client()
table = client.get_table("autoapply-488422.autoapply.job")

# Rebuild schema with clean field names
new_schema = [
    bigquery.SchemaField(field.name.strip(), field.field_type, mode=field.mode)
    for field in table.schema
]

table.schema = new_schema
client.update_table(table, ["schema"])
print("✅ Schema fixed!")