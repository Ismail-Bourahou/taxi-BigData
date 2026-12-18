import json
import os
from datetime import date
from pathlib import Path

import pandas as pd
import plotly.express as px
import streamlit as st
from pyspark.sql import functions as F

from data_loader import load_silver_data
from spark_session import create_spark_session

ZONE_GEOJSON_PATH = os.getenv(
    "ZONE_GEOJSON_PATH",
    str(Path(__file__).resolve().parents[1] / "data" / "reference" / "taxi_zones.geojson"),
)

st.set_page_config(
    page_title="NYC Taxi | Analyse interactive",
    page_icon="🚕",
    layout="wide",
    initial_sidebar_state="expanded",
)

st.markdown(
    """
    <style>
    .block-container {padding-top: 1.4rem; padding-bottom: 2rem;}
    [data-testid="stMetric"] {
        background: #202938 !important;
        border: 1px solid #39465a !important;
        padding: 14px 16px;
        border-radius: 12px;
    }
    [data-testid="stMetricLabel"], [data-testid="stMetricLabel"] p {
        color: #cbd5e1 !important;
        font-size: .88rem;
    }
    [data-testid="stMetricValue"], [data-testid="stMetricValue"] div,
    [data-testid="stMetricValue"] p {
        color: #ffffff !important;
    }
    [data-testid="stMetricDelta"] {color: #cbd5e1 !important;}
    </style>
    """,
    unsafe_allow_html=True,
)

st.title("🚕 NYC Taxi Analytics")
st.caption("Exploration interactive des départs, des trajets et des revenus — couche Silver")


@st.cache_resource(show_spinner="Connexion au cluster Spark…")
def get_spark():
    return create_spark_session()


@st.cache_resource(show_spinner="Lecture de Silver depuis MinIO…")
def get_data():
    return load_silver_data(get_spark())


@st.cache_resource(show_spinner=False)
def get_zone_geojson():
    with open(ZONE_GEOJSON_PATH, encoding="utf-8") as geo_file:
        return json.load(geo_file)


def valid_flag(df, name, fallback=None):
    if name in df.columns:
        return F.coalesce(F.col(name).cast("boolean"), F.lit(False))
    if fallback is not None:
        return fallback
    return F.lit(True)


@st.cache_data(ttl=900, show_spinner="Calcul des indicateurs dans Spark…")
def compute_dashboard_data(months, boroughs, start_date, end_date,
                           hour_min, hour_max, weekends_only, cache_version):
    """Renvoie des agrégats compacts; seuls les agrégats sont collectés en Pandas."""
    df = get_data()
    if months:
        df = df.filter(F.col("source_month").isin(list(months)))
    if boroughs:
        df = df.filter(F.col("pickup_borough").isin(list(boroughs)))
    df = df.filter(F.col("pickup_date").between(start_date, end_date))
    if "pickup_hour" in df.columns:
        df = df.filter(F.col("pickup_hour").between(hour_min, hour_max))
    if weekends_only and "is_weekend" in df.columns:
        df = df.filter(F.col("is_weekend") == 1)

    duration_ok = valid_flag(
        df, "valid_duration",
        F.col("duration_minutes").between(1.0, 180.0),
    )
    distance_ok = valid_flag(
        df, "valid_distance",
        F.col("trip_distance").between(0.01, 100.0),
    )
    fare_ok = valid_flag(
        df, "valid_fare",
        F.col("fare_amount").between(0.0, 500.0) if "fare_amount" in df.columns else None,
    )
    total_ok = valid_flag(
        df, "valid_total",
        F.col("total_amount").between(0.0, 600.0),
    )

    agg_exprs = [
        F.count(F.lit(1)).alias("departures"),
        F.sum(F.when(duration_ok, 1).otherwise(0)).alias("valid_duration_count"),
        F.avg(F.when(duration_ok, F.col("duration_minutes"))).alias("avg_duration"),
        F.sum(F.when(distance_ok, 1).otherwise(0)).alias("valid_distance_count"),
        F.avg(F.when(distance_ok, F.col("trip_distance"))).alias("avg_distance"),
        F.sum(F.when(total_ok, F.col("total_amount")).otherwise(0.0)).alias("revenue"),
        F.sum(F.when(total_ok, 1).otherwise(0)).alias("valid_total_count"),
    ]
    if "fare_amount" in df.columns:
        agg_exprs.extend([
            F.avg(F.when(fare_ok, F.col("fare_amount"))).alias("avg_fare"),
            F.sum(F.when(fare_ok, 1).otherwise(0)).alias("valid_fare_count"),
        ])
    kpi_row = df.agg(*agg_exprs).first().asDict()

    daily = (
        df.groupBy("pickup_date")
        .agg(
            F.count(F.lit(1)).alias("departures"),
            F.avg(F.when(duration_ok, F.col("duration_minutes"))).alias("avg_duration"),
            F.sum(F.when(total_ok, F.col("total_amount")).otherwise(0.0)).alias("revenue"),
        )
        .orderBy("pickup_date")
        .toPandas()
    )

    if "pickup_hour" in df.columns:
        hourly = (
            df.groupBy("pickup_hour")
            .agg(
                F.count(F.lit(1)).alias("departures"),
                F.avg(F.when(duration_ok, F.col("duration_minutes"))).alias("avg_duration"),
            )
            .orderBy("pickup_hour")
            .toPandas()
        )
    else:
        hourly = pd.DataFrame()

    if "pickup_day" in df.columns:
        weekday = (
            df.groupBy("pickup_day")
            .agg(
                F.count(F.lit(1)).alias("departures"),
                F.avg(F.when(duration_ok, F.col("duration_minutes"))).alias("avg_duration"),
            )
            .orderBy("pickup_day")
            .toPandas()
        )
        weekday_names = {1: "Dimanche", 2: "Lundi", 3: "Mardi", 4: "Mercredi",
                         5: "Jeudi", 6: "Vendredi", 7: "Samedi"}
        if not weekday.empty:
            weekday["day_name"] = weekday["pickup_day"].map(weekday_names)
    else:
        weekday = pd.DataFrame()

    borough = (
        df.groupBy("pickup_borough")
        .agg(
            F.count(F.lit(1)).alias("departures"),
            F.sum(F.when(total_ok, F.col("total_amount")).otherwise(0.0)).alias("revenue"),
            F.avg(F.when(duration_ok, F.col("duration_minutes"))).alias("avg_duration"),
        )
        .orderBy(F.desc("departures"))
        .toPandas()
    )

    if "PULocationID" in df.columns:
        zone_map = (
            df.groupBy("PULocationID")
            .agg(
                F.count(F.lit(1)).alias("departures"),
                F.avg(F.when(duration_ok, F.col("duration_minutes"))).alias("avg_duration"),
                F.sum(F.when(total_ok, F.col("total_amount")).otherwise(0.0)).alias("revenue"),
            )
            .toPandas()
        )
    else:
        zone_map = pd.DataFrame(columns=["PULocationID", "departures", "avg_duration", "revenue"])

    if "pickup_zone" in df.columns:
        zone = (
            df.groupBy("pickup_zone")
            .agg(
                F.count(F.lit(1)).alias("departures"),
                F.avg(F.when(duration_ok, F.col("duration_minutes"))).alias("avg_duration"),
            )
            .orderBy(F.desc("departures"))
            .limit(30)
            .toPandas()
        )
    else:
        zone = pd.DataFrame()

    return {
        "kpi": kpi_row,
        "daily": daily,
        "hourly": hourly,
        "weekday": weekday,
        "borough": borough,
        "zone": zone,
        "zone_map": zone_map,
    }


def as_number(value, default=0.0):
    return default if value is None else float(value)


def chart_layout(fig):
    fig.update_layout(
        template="plotly_white",
        margin=dict(l=12, r=12, t=55, b=12),
        hoverlabel=dict(font_size=13),
        legend_title_text="",
    )
    return fig


try:
    df = get_data()
except Exception as exc:
    st.error(f"Impossible de lire Silver ou de se connecter à Spark/MinIO : {exc}")
    st.info("Vérifiez que Spark et MinIO sont démarrés et que la table s3a://silver/trips/ existe.")
    st.stop()

if st.sidebar.button("↻ Recharger les données", use_container_width=True):
    get_data.clear()
    compute_dashboard_data.clear()
    st.rerun()

st.sidebar.header("Filtres")
# Valeurs du jeu de données du projet : éviter des .distinct().collect() sur
# les 11 millions de lignes à chaque démarrage de l’application.
months = ["2026-01", "2026-02", "2026-03"]
boroughs = ["Bronx", "Brooklyn", "EWR", "Manhattan", "Queens", "Staten Island", "Unknown"]

selected_months = st.sidebar.multiselect("Mois source", months, default=months)
selected_boroughs = st.sidebar.multiselect("Arrondissement de départ", boroughs, default=boroughs)

date_selection = st.sidebar.date_input(
    "Période de prise en charge",
    value=(date(2026, 1, 1), date(2026, 3, 31)),
)
if isinstance(date_selection, (tuple, list)):
    if len(date_selection) == 2:
        start_date, end_date = date_selection
    elif len(date_selection) == 1:
        start_date = end_date = date_selection[0]
    else:
        start_date, end_date = min_date, max_date
else:
    start_date = end_date = date_selection

hour_min, hour_max = 0, 23
if "pickup_hour" in df.columns:
    hour_min, hour_max = st.sidebar.slider("Heures de départ", 0, 23, (0, 23))
weekends_only = False
if "is_weekend" in df.columns:
    weekends_only = st.sidebar.toggle("Week-ends uniquement", value=False)

with st.sidebar.expander("Définition des indicateurs"):
    st.caption("Départs : lignes Silver avec les filtres choisis. Les moyennes de durée, distance et tarif utilisent uniquement leurs valeurs valides. Le revenu utilise les montants totaux valides.")

loading = st.empty()
loading.info("Les filtres sont prêts. Spark calcule les indicateurs et graphiques à partir de Silver…")
try:
    results = compute_dashboard_data(
        tuple(selected_months), tuple(selected_boroughs), start_date, end_date,
        hour_min, hour_max, weekends_only, 1,
    )
    loading.empty()
except Exception as exc:
    loading.empty()
    st.error(f"Erreur pendant le calcul des indicateurs : {exc}")
    st.stop()

kpi = results["kpi"]
departures = int(kpi.get("departures") or 0)
if departures == 0:
    st.warning("Aucun trajet ne correspond aux filtres. Modifiez la période ou les filtres.")
    st.stop()

st.caption(f"Période affichée : {start_date:%d/%m/%Y} – {end_date:%d/%m/%Y} · {departures:,} départs")
metric_cols = st.columns(5)
metric_cols[0].metric("Départs enregistrés", f"{departures:,}")
metric_cols[1].metric("Durée moyenne valide", f"{as_number(kpi.get('avg_duration')):.1f} min", help=f"{int(kpi.get('valid_duration_count') or 0):,} durées valides")
metric_cols[2].metric("Distance moyenne valide", f"{as_number(kpi.get('avg_distance')):.2f} mi", help=f"{int(kpi.get('valid_distance_count') or 0):,} distances valides")
metric_cols[3].metric("Revenu total valide", f"${as_number(kpi.get('revenue')):,.0f}", help=f"{int(kpi.get('valid_total_count') or 0):,} montants valides")
if "avg_fare" in kpi:
    metric_cols[4].metric("Tarif moyen valide", f"${as_number(kpi.get('avg_fare')):.2f}", help=f"{int(kpi.get('valid_fare_count') or 0):,} tarifs valides")
else:
    metric_cols[4].metric("Durées valides", f"{int(kpi.get('valid_duration_count') or 0):,}")

overview_tab, time_tab, zone_tab, finance_tab, quality_tab = st.tabs(
    ["Vue générale", "Temps", "Zones", "Revenus", "Qualité des données"]
)

with overview_tab:
    left, right = st.columns([1.6, 1])
    with left:
        daily = results["daily"]
        if not daily.empty:
            daily_metric = st.selectbox(
                "Indicateur quotidien",
                ["Départs", "Durée moyenne valide", "Revenu valide"],
                key="daily_metric",
            )
            daily_y = {"Départs": "departures", "Durée moyenne valide": "avg_duration", "Revenu valide": "revenue"}[daily_metric]
            fig = px.line(daily, x="pickup_date", y=daily_y, markers=True,
                          title=f"{daily_metric} par jour",
                          labels={"pickup_date": "Date", daily_y: daily_metric})
            st.plotly_chart(chart_layout(fig), use_container_width=True)
    with right:
        borough = results["borough"]
        if not borough.empty:
            fig = px.pie(borough, names="pickup_borough", values="departures",
                         hole=0.52, title="Répartition des départs")
            st.plotly_chart(chart_layout(fig), use_container_width=True)
            st.dataframe(borough.rename(columns={"pickup_borough": "Arrondissement", "departures": "Départs", "revenue": "Revenu valide ($)", "avg_duration": "Durée moyenne (min)"}), hide_index=True, use_container_width=True)

with time_tab:
    c1, c2 = st.columns(2)
    hourly = results["hourly"]
    if not hourly.empty:
        with c1:
            fig = px.bar(hourly, x="pickup_hour", y="departures", title="Départs par heure",
                         labels={"pickup_hour": "Heure de départ", "departures": "Départs"},
                         color="departures", color_continuous_scale="Blues")
            fig.update_xaxes(dtick=1)
            st.plotly_chart(chart_layout(fig), use_container_width=True)
        with c2:
            fig = px.line(hourly, x="pickup_hour", y="avg_duration", markers=True,
                          title="Durée moyenne valide par heure",
                          labels={"pickup_hour": "Heure de départ", "avg_duration": "Minutes"})
            fig.update_xaxes(dtick=1)
            st.plotly_chart(chart_layout(fig), use_container_width=True)
    weekday = results["weekday"]
    if not weekday.empty:
        fig = px.bar(weekday, x="day_name", y="departures", title="Départs par jour de la semaine",
                     category_orders={"day_name": ["Lundi", "Mardi", "Mercredi", "Jeudi", "Vendredi", "Samedi", "Dimanche"]},
                     labels={"day_name": "Jour", "departures": "Départs"}, color="departures", color_continuous_scale="Teal")
        st.plotly_chart(chart_layout(fig), use_container_width=True)

with zone_tab:
    st.subheader("Carte interactive des zones TLC")
    st.caption("Survolez une zone pour voir son nom, son arrondissement et ses indicateurs. Utilisez les outils de la carte pour zoomer et vous déplacer.")
    try:
        geojson = get_zone_geojson()
        map_data = results["zone_map"].copy()
        if map_data.empty:
            st.info("Aucune zone de départ n’est disponible avec ces filtres.")
        else:
            map_data["PULocationID"] = map_data["PULocationID"].astype(int)
            zone_shapes = pd.DataFrame([
                {
                    "PULocationID": int(feature["properties"]["locationid"]),
                    "zone_name": feature["properties"].get("zone", "Zone inconnue"),
                    "borough": feature["properties"].get("borough", "Inconnu"),
                }
                for feature in geojson["features"]
            ])
            map_data = zone_shapes.merge(map_data, on="PULocationID", how="left")
            map_data["location_id"] = map_data["PULocationID"].astype(str)
            map_data["departures"] = map_data["departures"].fillna(0).astype(int)
            map_data["revenue"] = map_data["revenue"].fillna(0.0)
            map_metric = st.selectbox(
                "Colorer les zones selon",
                ["Départs enregistrés", "Durée moyenne valide", "Revenu valide"],
                key="zone_map_metric",
            )
            metric_column = {
                "Départs enregistrés": "departures",
                "Durée moyenne valide": "avg_duration",
                "Revenu valide": "revenue",
            }[map_metric]
            color_scale = "YlOrRd" if metric_column == "departures" else "Viridis"
            map_fig = px.choropleth_map(
                map_data,
                geojson=geojson,
                locations="location_id",
                featureidkey="properties.locationid",
                color=metric_column,
                hover_name="zone_name",
                hover_data={
                    "PULocationID": True,
                    "borough": True,
                    "departures": ":,",
                    "avg_duration": ":.1f",
                    "revenue": ":$,.0f",
                },
                color_continuous_scale=color_scale,
                map_style="open-street-map",
                center={"lat": 40.7128, "lon": -74.0060},
                zoom=8.5,
                opacity=0.72,
                title=f"{map_metric} par zone de départ",
                labels={
                    "PULocationID": "Identifiant TLC",
                    "zone_name": "Zone",
                    "borough": "Arrondissement",
                    "departures": "Départs",
                    "avg_duration": "Durée moyenne (min)",
                    "revenue": "Revenu ($)",
                    metric_column: map_metric,
                },
            )
            map_fig.update_layout(height=650)
            st.plotly_chart(map_fig, use_container_width=True)
    except FileNotFoundError:
        st.warning(f"Fichier de géométrie des zones introuvable : {ZONE_GEOJSON_PATH}")
    except Exception as exc:
        st.warning(f"La carte des zones n’a pas pu être chargée : {exc}")

    zone = results["zone"]
    if zone.empty:
        st.info("Les noms des zones ne sont pas disponibles dans Silver.")
    else:
        st.subheader("Classement des zones")
        max_zones = max(1, min(30, len(zone)))
        top_n = st.slider("Nombre de zones à afficher", 1, max_zones, min(15, max_zones))
        zone_view = zone.head(top_n).sort_values("departures")
        fig = px.bar(zone_view, x="departures", y="pickup_zone", orientation="h",
                     color="avg_duration", color_continuous_scale="Viridis",
                     title=f"Top {top_n} des zones de départ",
                     labels={"departures": "Départs", "pickup_zone": "Zone", "avg_duration": "Durée moyenne (min)"},
                     hover_data={"avg_duration": ":.1f"})
        st.plotly_chart(chart_layout(fig), use_container_width=True)
        st.dataframe(zone.rename(columns={"pickup_zone": "Zone", "departures": "Départs", "avg_duration": "Durée moyenne (min)"}), hide_index=True, use_container_width=True)

with finance_tab:
    borough = results["borough"]
    if not borough.empty:
        fig = px.bar(borough.sort_values("revenue", ascending=False), x="pickup_borough", y="revenue",
                     color="revenue", color_continuous_scale="Greens", title="Revenu total valide par arrondissement",
                     labels={"pickup_borough": "Arrondissement", "revenue": "Revenu ($)"},
                     hover_data={"departures": True})
        st.plotly_chart(chart_layout(fig), use_container_width=True)
        st.caption("Les revenus additionnent uniquement les montants marqués valides dans Silver.")

with quality_tab:
    quality_rows = []
    for label, key in [("Durée", "valid_duration_count"), ("Distance", "valid_distance_count"), ("Montant total", "valid_total_count")]:
        if key in kpi:
            count = int(kpi.get(key) or 0)
            quality_rows.append({"Mesure": label, "Valides": count, "Invalides ou absents": max(departures - count, 0), "Taux valide (%)": 100 * count / departures if departures else 0})
    quality = pd.DataFrame(quality_rows)
    fig = px.bar(quality, x="Mesure", y="Taux valide (%)", color="Mesure", range_y=[0, 100],
                 title="Part des mesures valides", text_auto=".1f")
    st.plotly_chart(chart_layout(fig), use_container_width=True)
    st.dataframe(quality, hide_index=True, use_container_width=True)

st.divider()
st.caption("NYC Taxi Big Data · Spark · Apache Hudi · MinIO · Streamlit")
