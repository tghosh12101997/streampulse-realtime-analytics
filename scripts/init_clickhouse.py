from pathlib import Path
import clickhouse_connect

client = clickhouse_connect.get_client(
    host="localhost",
    port=8123,
    username="streampulse",
    password="streampulse"
)
sql = Path('db/clickhouse/init.sql').read_text(encoding='utf-8')
for statement in [s.strip() for s in sql.split(';') if s.strip()]:
    client.command(statement)
print('ClickHouse schema initialized.')
