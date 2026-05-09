import streamlit as st
import pandas as pd
import time
import logging
from google import genai
from qdrant_client import QdrantClient

# Setting logging to WARNING
logging.basicConfig(level=logging.WARNING)

# ==========================================
# 1. CONFIGURATIONS
# ==========================================
GEMINI_API_KEY = "YOUR_GEMINI_API_KEY_HERE" 
COLLECTION_NAME = "realtime_events"

# ==========================================
# 2. CLIENT INITIALIZATION (Cached)
# ==========================================
@st.cache_resource
def init_clients():
    try:
        ai_client = genai.Client(api_key=GEMINI_API_KEY)
        q_client = QdrantClient("http://localhost:6333")
        return ai_client, q_client
    except Exception as e:
        st.error(f"Backend Connection Error: {e}")
        return None, None

ai_client, q_client = init_clients()

# ==========================================
# 3. CORE AI RAG LOGIC
# ==========================================
def ask_live_rag(query: str):
    try:
        # 1. Embed User Query
        res = ai_client.models.embed_content(model="gemini-embedding-2", contents=query)
        query_vector = res.embeddings[0].values

        # 2. Search Qdrant
        response = q_client.query_points(
            collection_name=COLLECTION_NAME, 
            query=query_vector, 
            limit=5
        )
        
        if not response.points:
            return "⚠️ No relevant live data found in Qdrant yet."

        # 3. Construct Context
        context_text = "\n".join([f"[{p.payload.get('timestamp')}] {p.payload.get('text')}" for p in response.points])
        
        # 4. Final Synthesis
        prompt = f"""
        SYSTEM ROLE: Professional Market Analyst. Use ONLY the context below.
        CONTEXT: {context_text}
        USER QUERY: {query}
        """
        ans = ai_client.models.generate_content(model="gemini-2.5-flash", contents=prompt)
        return ans.text
    except Exception as e:
        return f"❌ AI Error: {str(e)}"

# ==========================================
# 4. DATA FETCHING LOGIC
# ==========================================
def fetch_backend_stats():
    try:
        count = q_client.count(collection_name=COLLECTION_NAME).count
        # Pull batch to find the newest ticks
        records, _ = q_client.scroll(collection_name=COLLECTION_NAME, limit=100, with_payload=True)
        
        if not records:
            return count, pd.DataFrame()

        data = [{"Timestamp": r.payload.get('timestamp'), "Price": r.payload.get('price'), "Symbol": r.payload.get('symbol')} for r in records]
        df = pd.DataFrame(data).sort_values(by="Timestamp", ascending=False).head(10).reset_index(drop=True)
        return count, df
    except:
        return 0, pd.DataFrame()

# ==========================================
# 5. UI LAYOUT & STATE MANAGEMENT
# ==========================================
st.set_page_config(page_title="Live Market Dashboard", layout="wide")

# Sidebar Controls
st.sidebar.title("🛠️ System Controls")
refresh_mode = st.sidebar.radio("Refresh Mode", ["Manual Only", "Auto-Refresh (10s)"])
manual_refresh = st.sidebar.button("🔄 Refresh Data Now")

st.title("📈 Real-Time Market Intelligence Dashboard")
st.markdown("---")

# Initialize Chat History if it doesn't exist
if "messages" not in st.session_state:
    st.session_state.messages = []

col_left, col_right = st.columns([1, 1.5], gap="large")

# --- LEFT PANEL: BACKEND MONITOR ---
with col_left:
    st.header("⚙️ Backend Monitor")
    total_count, df_latest = fetch_backend_stats()
    
    st.metric(label="Total Indexed Ticks", value=total_count)
    
    st.subheader("Latest Ingested Data")
    if not df_latest.empty:
        # Formatting to show full price precision
        st.dataframe(df_latest.style.format({"Price": "{:.4f}"}), use_container_width=True)
    else:
        st.info("Waiting for data stream...")

    st.markdown("---")
    if st.button("📥 Prepare Full Database CSV"):
        all_records = []
        next_offset = None
        while True:
            recs, next_offset = q_client.scroll(COLLECTION_NAME, limit=100, offset=next_offset)
            all_records.extend([r.payload for r in recs])
            if next_offset is None: break
        st.download_button("Download CSV", pd.DataFrame(all_records).to_csv(index=False), "market_data.csv", "text/csv")

# --- RIGHT PANEL: AI CHAT ---
with col_right:
    st.header("💬 AI Analyst Chat")
    
    # Display chat history from session state
    for m in st.session_state.messages:
        with st.chat_message(m["role"]):
            st.markdown(m["content"])

    # Chat Input with logic to prevent double-triggering
    if prompt := st.chat_input("Ask about the latest market data..."):
        # Append and display user message
        st.session_state.messages.append({"role": "user", "content": prompt})
        with st.chat_message("user"):
            st.markdown(prompt)
        
        # Generate and display AI response
        with st.chat_message("assistant"):
            with st.spinner("Analyzing live stream..."):
                response = ask_live_rag(prompt)
                st.markdown(response)
        
        # Append AI message
        st.session_state.messages.append({"role": "assistant", "content": response})
        # Force an immediate rerun to clear the input widget and finalize the chat state
        st.rerun()

# ==========================================
# 6. REFRESH LOGIC
# ==========================================
if manual_refresh:
    st.rerun()

if refresh_mode == "Auto-Refresh (10s)":
    time.sleep(10)
    st.rerun()