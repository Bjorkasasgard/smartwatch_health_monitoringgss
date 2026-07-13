import psycopg2

conn_str = "postgresql://postgres.kyfdbcwxwwlneyxaklyg:#SmartHelathMonitoring01@aws-0-ap-southeast-1.pooler.supabase.com:6543/postgres"

try:
    conn = psycopg2.connect(conn_str)
    cursor = conn.cursor()
    cursor.execute("""
        CREATE TABLE IF NOT EXISTS vitals (
            id SERIAL PRIMARY KEY,
            heart_rate_bpm FLOAT,
            saturasi_oksigen FLOAT,
            gejala_pusing FLOAT,
            prediction FLOAT,
            timestamp TIMESTAMP
        );
    """)
    conn.commit()
    cursor.close()
    conn.close()
    print("Table created successfully!")
except Exception as e:
    print(f"Error: {e}")
