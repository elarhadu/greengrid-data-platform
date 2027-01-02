"""GreenGrid energy intelligence, rendered as a custom Streamlit v2 component."""
from pathlib import Path
import streamlit as st
from data_access import load_gold_tables
from presentation import build_payload, PAGES

st.set_page_config(page_title='GreenGrid | Energy intelligence',page_icon='🌿',layout='wide',initial_sidebar_state='collapsed')
st.markdown('''<style>
.stApp {background:#18252d;}
.stMainBlockContainer,.block-container {max-width:none!important;width:100%!important;padding:0!important;margin:0!important;}
[data-testid="stHeader"] {display:none!important;height:0;}
[data-testid="stToolbar"] {display:none;}
[data-testid="stVerticalBlock"] {gap:0!important;}
[data-testid="stMain"] {padding:0!important;}
</style>''',unsafe_allow_html=True)
BASE=Path(__file__).resolve().parent/'frontend'
KEY='greengrid_custom_dashboard'

@st.cache_data(ttl=600,show_spinner=False)
def load_data():
    return load_gold_tables()

if 'gg_ui_state' not in st.session_state:
    st.session_state.gg_ui_state={'page':'Overview'}


def handle_action():
    component_state=st.session_state.get(KEY)
    action=component_state.get("action") if isinstance(component_state,dict) else getattr(component_state,"action",None)
    if not isinstance(action,dict):return
    state=dict(st.session_state.gg_ui_state)
    kind=action.get('kind')
    if kind=='navigate' and action.get('page') in PAGES:
        state['page']=action['page']
    elif kind=='filters':
        for field in ['start','end']:
            value=action.get(field)
            if isinstance(value,str) and len(value)==10:
                try:
                    from datetime import date
                    date.fromisoformat(value);state[field]=value
                except ValueError:pass
        for field in ['technologies','statuses','asset_technologies']:
            if isinstance(action.get(field),list):
                state[field]=[v for v in action[field] if isinstance(v,str)]
    elif kind=='refresh':
        load_data.clear()
    st.session_state.gg_ui_state=state

try:
    with st.spinner('Loading GreenGrid analytics…'):
        daily,capacity=load_data()
    if daily.empty or capacity.empty:
        st.error('The Gold tables are empty. Run the transformation workflow first.');st.stop()
    payload=build_payload(daily,capacity,st.session_state.gg_ui_state)
except Exception as exc:
    st.error(f'Unable to load GreenGrid data ({type(exc).__name__}). Check your Databricks connection and table schemas.')
    st.exception(exc);st.stop()

# Streamlit 1.69 (installed in this project) supports bidirectional v2 components.
greengrid=st.components.v2.component('greengrid_dashboard',html='<div id="gg-root"></div>',css=(BASE/'style.css').read_text(encoding='utf-8'),js=(BASE/'app.js').read_text(encoding='utf-8'),isolate_styles=True)
greengrid(data=payload,key=KEY,on_action_change=handle_action)
