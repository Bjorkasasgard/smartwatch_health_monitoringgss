import streamlit as st
import pandas as pd
import glob
import time
import os

st.set_page_config(
    page_title="Live Health Monitor", 
    layout="wide"
)

# Language configuration
# We use columns to put the language selector on the top right
col_title, col_lang = st.columns([5, 1])

with col_lang:
    lang = st.selectbox("Language", ["ID", "EN"], label_visibility="collapsed")

texts = {
    "ID": {
        "title": "Dasbor Monitoring Kondisi Kritis",
        "subtitle": "Visualisasi membaca hasil prediksi real-time dari Apache Spark Streaming.",
        "hr": "Detak Jantung",
        "spo2": "Saturasi Oksigen (SpO2)",
        "dizzy": "Indikator Pusing",
        "yes": "Ya",
        "no": "Tidak",
        "critical": "PERINGATAN: KONDISI KRITIS",
        "normal": "KONDISI NORMAL",
        "chart_hr": "Tren Detak Jantung (30 Data Terakhir)",
        "chart_spo2": "Tren Oksigen (30 Data Terakhir)",
        "waiting": "Menunggu aliran data dari engine PySpark..."
    },
    "EN": {
        "title": "Patient Critical Condition Dashboard",
        "subtitle": "This visualization reads real-time predictions from Apache Spark Streaming.",
        "hr": "Heart Rate",
        "spo2": "Oxygen Saturation (SpO2)",
        "dizzy": "Dizziness Indicator",
        "yes": "Yes",
        "no": "No",
        "critical": "WARNING: CRITICAL CONDITION",
        "normal": "NORMAL CONDITION",
        "chart_hr": "Heart Rate Trend (Last 30 Data)",
        "chart_spo2": "Oxygen Trend (Last 30 Data)",
        "waiting": "Waiting for data stream from PySpark engine..."
    }
}

t = texts[lang]

with col_title:
    st.title(t["title"])
    st.markdown(t["subtitle"])

st.divider()

# Clean minimalist CSS
st.markdown("""
    <style>
    .status-box {
        padding: 20px;
        border-radius: 4px;
        text-align: center;
        font-weight: bold;
        font-size: 18px;
        color: white;
        margin-top: 5px;
    }
    .status-normal { background-color: #2e7d32; }
    .status-critical { background-color: #c62828; }
    </style>
""", unsafe_allow_html=True)

import psycopg2

def load_data():
    try:
        conn = psycopg2.connect("postgresql://postgres.kyfdbcwxwwlneyxaklyg:%23SmartHelathMonitoring01@aws-0-ap-southeast-1.pooler.supabase.com:5432/postgres")
        cursor = conn.cursor()
        # Fetch last 30 records
        cursor.execute("SELECT heart_rate_bpm, saturasi_oksigen, gejala_pusing, prediction FROM vitals ORDER BY timestamp DESC LIMIT 30;")
        rows = cursor.fetchall()
        
        if not rows:
            return pd.DataFrame()
            
        colnames = [desc[0] for desc in cursor.description]
        df = pd.DataFrame(rows, columns=colnames)
        conn.close()
        
        # Sort back to ASC for chart displaying
        return df.iloc[::-1].reset_index(drop=True)
    except Exception as e:
        return pd.DataFrame()

placeholder = st.empty()

# Alarm Sound URL (a simple short beep)
ALARM_URL = "https://actions.google.com/sounds/v1/alarms/beep_short.ogg"

while True:
    df = load_data()
    
    with placeholder.container():
        if not df.empty:
            latest_data = df.iloc[-1]
            
            col1, col2, col3, col4 = st.columns(4)
            
            col1.metric(t["hr"], f"{latest_data['heart_rate_bpm']} BPM")
            col2.metric(t["spo2"], f"{latest_data['saturasi_oksigen']} %")
            
            pusing = t["yes"] if latest_data['gejala_pusing'] == 1.0 else t["no"]
            col3.metric(t["dizzy"], pusing)
            
            if latest_data['prediction'] == 1.0:
                status_html = f"<div class='status-box status-critical'>{t['critical']}</div>"
                # Add audio tag for the alarm (autoplay)
                status_html += f'<audio autoplay><source src="{ALARM_URL}" type="audio/ogg"></audio>'
            else:
                status_html = f"<div class='status-box status-normal'>{t['normal']}</div>"
                
            col4.markdown(status_html, unsafe_allow_html=True)
            
            st.divider()
            
            col_chart1, col_chart2 = st.columns(2)
            
            with col_chart1:
                st.subheader(t["chart_hr"])
                st.line_chart(df['heart_rate_bpm'].tail(30))
                
            with col_chart2:
                st.subheader(t["chart_spo2"])
                st.line_chart(df['saturasi_oksigen'].tail(30), color="#00d4ff")
            
        else:
            st.info(t["waiting"])
            
    time.sleep(2)