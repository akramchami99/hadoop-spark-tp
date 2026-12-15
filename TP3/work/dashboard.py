"""Exercice 8 et interface finale. Les données viennent de WebHDFS."""
import json
import pandas as pd
import streamlit as st
import plotly.express as px
from meteo import fs, dossier

st.set_page_config(page_title="Météo urbaine", page_icon="🌤", layout="wide")
st.title("Météo urbaine")
st.caption("Observations en UTC · Données Open-Meteo · Mise à jour toutes les 30 secondes")


def liste(path):
    if fs.status(path, strict=False):
        return sorted(fs.list(path))
    return []


def lire(path):
    if not fs.status(path, strict=False):
        return pd.DataFrame()
    with fs.read(path, encoding="utf-8") as f:
        return pd.DataFrame([json.loads(l) for l in f if l.strip()]).drop_duplicates()


def courbe(df, x, y, titre, couleur):
    fig = px.line(df, x=x, y=y, markers=len(df)<30, title=titre,
                  color_discrete_sequence=[couleur])
    fig.update_layout(height=315,margin=dict(t=55,l=10,r=15,b=15),
                      xaxis_title=None,yaxis_title=None,hovermode="x unified")
    st.plotly_chart(fig,use_container_width=True)


@st.fragment(run_every=30)
def affichage():
    pays = liste("/hdfs-data")
    if not pays:
        st.info("En attente des premières données dans HDFS.")
        return
    a,b = st.columns(2)
    country = a.selectbox("Pays",pays)
    villes = liste("/hdfs-data/"+country)
    city = b.selectbox("Ville",villes)
    base = dossier(country,city)
    obs = lire(base+"/mesures.json")
    profils = liste(base+"/seasonal_profile_enriched")
    profil = lire(base+"/seasonal_profile_enriched/"+profils[-1]+"/profile.json") if profils else pd.DataFrame()
    direct,histo,compare,anomalies = st.tabs(["Direct","Historique","Comparaison","Anomalies"])
    with direct:
        if obs.empty:
            st.info("Aucune mesure enregistrée pour cette ville.")
        else:
            obs = obs.sort_values("event_time").drop_duplicates("event_time",keep="last")
            dernier = obs.iloc[-1]
            a,b,c = st.columns(3)
            a.metric("Température",f"{dernier.temperature:.1f} °C")
            b.metric("Vent",f"{dernier.windspeed:.2f} m/s")
            c.metric("Heure UTC",dernier.event_time[11:16])
            courbe(obs,"event_time","temperature","Température (°C)","#df6232")
            courbe(obs,"event_time","windspeed","Vitesse du vent (m/s)","#147790")
            alertes = lire(base+"/alerts.json")
            counts = pd.DataFrame(index=["level_1","level_2"])
            for nom,col in [("Vent","wind_alert_level"),("Chaleur","heat_alert_level")]:
                counts[nom] = alertes[col].value_counts() if not alertes.empty else 0
            st.subheader("Alertes par niveau")
            st.bar_chart(counts.fillna(0),stack=False)
            fen = lire(base+"/agregats.json")
            if not fen.empty:
                st.write("Fenêtres glissantes de cinq minutes")
                st.dataframe(fen.drop_duplicates("start",keep="last").sort_values("start",ascending=False).head(20),
                             hide_index=True,use_container_width=True)
        modes = []
        for p in pays:
            logs = pd.concat([lire(dossier(p,v)+"/mesures.json") for v in liste("/hdfs-data/"+p)],
                             ignore_index=True)
            if not logs.empty:
                modes.append({"Pays":p,"Code météo le plus fréquent":int(logs.weather_code.mode().iloc[0])})
        if modes:
            st.dataframe(modes,hide_index=True)
    with histo:
        mois = lire(base+"/historique_mensuel.json")
        if mois.empty:
            st.info("Lancer le calcul des profils pour afficher l'historique.")
        else:
            courbe(mois,"mois","temperature","Température mensuelle moyenne (°C)","#df6232")
            courbe(mois,"mois","vent","Vent mensuel moyen (m/s)","#147790")
            st.write("Précipitations mensuelles (mm)")
            st.bar_chart(mois,x="mois",y="pluie")
            with fs.read(base+"/weather_records/records.json",encoding="utf-8") as f:
                rec = json.loads(f.read())
            st.subheader(f"Records de {rec['debut']} à {rec['fin']}")
            noms = {"chaud":"Maximum (°C)","froid":"Minimum (°C)","rafale":"Rafale (m/s)",
                    "pluie":"Pluie sur 24 h (mm)","pluie_7j":"Pluie sur 7 jours (mm, date de fin)"}
            st.dataframe([{"Record":v, "Date":rec[k]["date"],"Valeur":rec[k]["valeur"]}
                          for k,v in noms.items()],hide_index=True,use_container_width=True)
    with compare:
        if profil.empty:
            st.info("Profil saisonnier indisponible.")
        else:
            if not obs.empty:
                ref = profil[profil.month==int(dernier.event_time[5:7])].iloc[0]
                a,b,c = st.columns(3)
                a.metric("Température du mois",f"{ref.temp_mean:.1f} °C",f"{dernier.temperature-ref.temp_mean:+.1f} °C observés")
                b.metric("Vent du mois",f"{ref.wind_mean:.2f} m/s",f"{dernier.windspeed-ref.wind_mean:+.2f} m/s observés")
                c.metric("Heures avec alerte",f"{ref.alert_probabilities:.1%}")
            courbe(profil,"month","alert_probabilities","Part des heures avec alerte par mois","#147790")
            st.dataframe(profil,hide_index=True,use_container_width=True)
    with anomalies:
        tables = [lire(f"{base}/anomalies/{an}/{m}/anomalies.json")
                  for an in liste(base+"/anomalies") for m in liste(f"{base}/anomalies/{an}")]
        if tables:
            st.dataframe(pd.concat(tables).sort_values("event_time",ascending=False),hide_index=True,
                         use_container_width=True)
        else:
            st.info("Aucune anomalie enregistrée.")
    st.caption("Source · [Open-Meteo](https://open-meteo.com/) · CC BY 4.0")


affichage()
