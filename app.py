import streamlit as st
import pandas as pd
import folium
from streamlit_folium import st_folium

st.set_page_config(page_title="Iceland Airports", layout="centered")
st.title("🇮🇸 Iceland Airports & Navaids")

@st.cache_data
def load_data():
    # Load directly from OurAirports open data
    airports = pd.read_csv("https://github.io")
    runways = pd.read_csv("https://github.io")
    navaids = pd.read_csv("https://github.io")
    
    is_airports = airports[airports["iso_country"] == "IS"].copy()
    is_runways = runways[runways["airport_ident"].isin(is_airports["ident"])]
    is_navaids = navaids[navaids["iso_country"] == "IS"]
    return is_airports, is_runways, is_navaids

airports, runways, navaids = load_data()

# 1. Airport Selector Dropdown
selected_name = st.selectbox("Select an Airport", airports["name"].sort_values())
airport = airports[airports["name"] == selected_name].iloc[0]
ident = airport["ident"]

# 2. Display Airport & Runway Metrics
st.subheader(f"{airport['name']} ({ident})")
st.write(f"**Elevation:** {airport['elevation_ft']} ft | **Type:** {airport['type']}")

apt_runways = runways[runways["airport_ident"] == ident]
if not apt_runways.empty:
    for _, rwy in apt_runways.iterrows():
        st.info(f"**Runway {rwy['le_ident']}/{rwy['he_ident']}**: {rwy['length_ft']} ft × {rwy['width_ft']} ft — Surface: `{rwy['surface']}`")
else:
    st.warning("No runway data listed.")

# 3. Interactive Map centered on selected airport
m = folium.Map(location=[airport["latitude_deg"], airport["longitude_deg"]], zoom_start=9)

# Plot all Iceland airports (Blue)
for _, row in airports.iterrows():
    folium.Marker(
        [row["latitude_deg"], row["longitude_deg"]],
        popup=f"{row['name']} ({row['ident']})",
        icon=folium.Icon(color="blue", icon="plane", prefix="fa")
    ).add_to(m)

# Plot nearby Navaids (Green)
for _, nav in navaids.iterrows():
    folium.Marker(
        [nav["latitude_deg"], nav["longitude_deg"]],
        popup=f"NAVAID: {nav['name']} ({nav['ident']}) - {nav['type']} ({nav['frequency_khz']} kHz)",
        icon=folium.Icon(color="green", icon="broadcast-tower", prefix="fa")
    ).add_to(m)

st_folium(m, width=700, height=450)
