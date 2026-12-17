"""JobCompass - tableau de bord (Streamlit) branche sur la base de restitution PostgreSQL.

Onglets : temps reel (recommandations du streaming, delai), indicateurs batch (livrable 2),
modeles ML (metriques). La page se recharge toute seule toutes les DASHBOARD_REFRESH secondes.
"""
import json
import os
import time

import pandas as pd
import sqlalchemy as sa
import streamlit as st

REFRESH = int(os.getenv("DASHBOARD_REFRESH", "10"))
URL = sa.engine.URL.create(
    "postgresql+psycopg2",
    username=os.getenv("POSTGRES_USER", "jobcompass"),
    password=os.getenv("POSTGRES_PASSWORD", "jobcompass"),
    host=os.getenv("POSTGRES_HOST", "postgres"),
    port=5432,
    database=os.getenv("POSTGRES_DB", "jobcompass"),
)


@st.cache_resource
def engine():
    return sa.create_engine(URL, pool_pre_ping=True)


def q(sql, **params):
    """Execute une requete ; renvoie un DataFrame vide si la table n'existe pas encore."""
    try:
        with engine().connect() as c:
            return pd.read_sql(sa.text(sql), c, params=params)
    except Exception:
        return pd.DataFrame()


def tables():
    df = q("SELECT table_name FROM information_schema.tables WHERE table_schema = 'public'")
    return set(df["table_name"]) if not df.empty else set()


st.set_page_config(page_title="JobCompass", layout="wide")
st.title("JobCompass — tableau de bord")
st.caption(f"Recommandation d'offres d'emploi · actualisation automatique toutes les {REFRESH} s")
T = tables()
names = "LEFT JOIN offers o USING (job_id)" if "offers" in T else ""
cols = "o.position, o.company," if "offers" in T else ""

tab_rt, tab_batch, tab_ml = st.tabs(["Temps réel", "Indicateurs batch", "Modèles ML"])

# ---------------- Temps reel ----------------
with tab_rt:
    if "recommendations" not in T or q("SELECT 1 FROM recommendations LIMIT 1").empty:
        st.info("Aucune recommandation pour l'instant : lancez le job de streaming et le producteur.")
    else:
        k = q("SELECT COUNT(*) AS n, COUNT(DISTINCT candidate_id) AS c, "
              "MAX(prediction_time) AS last FROM recommendations")
        lat = q("SELECT ROUND(AVG(delai_moyen_s), 2) AS moy FROM "
                "(SELECT delai_moyen_s FROM stream_latency ORDER BY batch_id DESC LIMIT 20) t")
        c1, c2, c3, c4 = st.columns(4)
        c1.metric("Recommandations écrites", f"{int(k.n[0]):,}".replace(",", " "))
        c2.metric("Candidats servis", f"{int(k.c[0]):,}".replace(",", " "))
        c3.metric("Délai moyen (20 derniers lots)", f"{lat.moy[0]} s" if not lat.empty else "—")
        c4.metric("Dernière prédiction", str(k['last'][0])[:19])

        left, right = st.columns([2, 1])
        with left:
            st.subheader("Délai par micro-batch (s)")
            d = q("SELECT batch_id, delai_moyen_s, delai_max_s FROM stream_latency "
                  "ORDER BY batch_id DESC LIMIT 50")
            st.line_chart(d.set_index("batch_id").sort_index().astype(float))
        with right:
            st.subheader("Modèle utilisé")
            m = q("SELECT model, COUNT(*) AS n FROM recommendations GROUP BY model")
            st.bar_chart(m.set_index("model"))

        st.subheader("Dernières recommandations")
        last = q(f"""SELECT r.prediction_time, r.candidate_id, r.rank, {cols} r.model,
                            ROUND(r.score::numeric, 3) AS score
                     FROM recommendations r {names}
                     ORDER BY r.id DESC LIMIT 30""")
        st.dataframe(last, use_container_width=True, hide_index=True)

        st.subheader("Recommandations d'un candidat")
        cid = st.text_input("Identifiant du candidat (candidate_id)", key="cid")
        if cid:
            one = q(f"""SELECT r.rank, {cols} ROUND(r.score::numeric, 3) AS score, r.model,
                               r.prediction_time
                        FROM recommendations r {names}
                        WHERE r.candidate_id = :cid AND r.batch_id =
                              (SELECT MAX(batch_id) FROM recommendations WHERE candidate_id = :cid)
                        ORDER BY r.rank""", cid=cid)
            if one.empty:
                st.warning("Aucune recommandation en temps réel pour ce candidat.")
            st.dataframe(one, use_container_width=True, hide_index=True)

# ---------------- Indicateurs batch ----------------
with tab_batch:
    ind = sorted(t for t in T if t.startswith("ind_"))
    if not ind:
        st.info("Aucun indicateur : lancez batch/export_to_postgres.py.")
    for name in ind:
        st.subheader(name.removeprefix("ind_").replace("_", " ").capitalize())
        df = q(f'SELECT * FROM "{name}" LIMIT 500')
        num = list(df.select_dtypes("number").columns)
        txt = [c for c in df.columns if c not in num]
        if num and txt and len(df) > 1:
            st.bar_chart(df.set_index(txt[0])[num[:2]].head(30))
        st.dataframe(df, use_container_width=True, hide_index=True)

# ---------------- Modeles ML ----------------
with tab_ml:
    if "ml_metrics" not in T:
        st.info("Aucune métrique : lancez batch/export_to_postgres.py.")
    else:
        for _, row in q("SELECT name, json FROM ml_metrics ORDER BY name").iterrows():
            st.subheader(row["name"])
            st.json(json.loads(row["json"]))
    if "batch_recommendations" in T:
        n = q("SELECT COUNT(DISTINCT candidate_id) AS c FROM batch_recommendations")
        st.metric("Candidats avec un top 10 ALS (batch)", int(n.c[0]))

time.sleep(REFRESH)
st.rerun()
