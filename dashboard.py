import os
from io import BytesIO

import boto3
import pandas as pd
import streamlit as st
from botocore.config import Config
from botocore.exceptions import BotoCoreError, ClientError

st.set_page_config(page_title="Chicago Taxi", layout="wide")
st.title("Trajets de taxi à Chicago")
st.button("Actualiser les données")

s3 = boto3.client(
    "s3",
    endpoint_url=os.environ["S3_ENDPOINT"],
    config=Config(s3={"addressing_style": "path"}),
)


def lire_gold(nom):
    objet = s3.get_object(Bucket="chicago-taxi", Key=f"gold/{nom}.parquet")
    with objet["Body"] as contenu:
        return pd.read_parquet(BytesIO(contenu.read()))


try:
    jours = lire_gold("daily_kpis").sort_values("trip_date")
    zones = lire_gold("top_pickup_areas").sort_values("rang")
except (BotoCoreError, ClientError) as erreur:
    st.error(f"Lecture de Gold impossible. Vérifie MinIO et le dernier run Dagster. {erreur}")
    st.stop()

if jours.empty:
    st.info("Aucun indicateur journalier disponible.")
    st.stop()

jours["trip_date"] = pd.to_datetime(jours["trip_date"])
jours["montant_total_usd"] = jours["montant_total_usd"].astype(float)

debut = jours["trip_date"].min()
fin = jours["trip_date"].max()
st.caption(f"Période du {debut:%d/%m/%Y} au {fin:%d/%m/%Y}")

volume, montant = st.columns(2)
volume.metric("Nombre de trajets", f"{jours['nombre_trajets'].sum():,}".replace(",", " "))
total = jours["montant_total_usd"].sum(min_count=1)
montant.metric("Montant total", f"{total:,.2f} USD" if pd.notna(total) else "—")

gauche, droite = st.columns(2)
with gauche:
    st.subheader("Trajets par jour")
    st.bar_chart(jours, x="trip_date", y="nombre_trajets")
with droite:
    st.subheader("Montant par jour (USD)")
    st.bar_chart(jours, x="trip_date", y="montant_total_usd")

st.subheader("Durée moyenne par jour (min)")
st.line_chart(jours, x="trip_date", y="duree_moyenne_minutes")

st.subheader("Top 10 des zones de prise en charge")
st.dataframe(zones[["rang", "code_zone", "nombre_trajets"]], hide_index=True)