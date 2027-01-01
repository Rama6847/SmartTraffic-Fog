"""Fog : stockage SQLite local et envoi des mesures au Cloud (HTTP/REST)."""
import json
import os
import sqlite3
import threading
import time
import urllib.error
import urllib.request
from datetime import datetime, timezone

CLOUD_URL = os.environ.get(
    "CLOUD_URL", "https://smarttraffic-cloud-s6xr.onrender.com")
CLE_API = os.environ.get("CLE_API", "")   # meme valeur que dans Render
BASE = os.environ.get("FOG_DB", os.path.join(
    os.path.dirname(os.path.abspath(__file__)), "fog.db"))
INTERVALLE_CLOUD_S = 5     # une mesure sur 5 s part vers le Cloud

dernier_envoi_prevu = 0


def executer(requete, valeurs=()):
    db = sqlite3.connect(BASE, timeout=10)
    try:
        with db:
            return db.execute(requete, valeurs).fetchall()
    finally:
        db.close()


def creer_tables():
    # envoi : 0 = local seulement, 1 = a envoyer, 2 = envoye, 3 = refuse
    executer("CREATE TABLE IF NOT EXISTS mesures (id INTEGER PRIMARY KEY, "
             "recu_le TEXT, donnees TEXT, envoi INTEGER)")
    executer("CREATE TABLE IF NOT EXISTS alertes (id INTEGER PRIMARY KEY, "
             "recu_le TEXT, source TEXT, donnees TEXT)")


def maintenant():
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def enregistrer_mesure(donnees):
    global dernier_envoi_prevu
    envoi = 0
    if time.time() - dernier_envoi_prevu >= INTERVALLE_CLOUD_S:
        dernier_envoi_prevu = time.time()
        envoi = 1
    try:
        executer("INSERT INTO mesures (recu_le, donnees, envoi) "
                 "VALUES (?, ?, ?)", (maintenant(), json.dumps(donnees), envoi))
    except sqlite3.Error as erreur:
        print(f"[SQLite] {erreur}")


def enregistrer_alerte(source, donnees):
    try:
        executer("INSERT INTO alertes (recu_le, source, donnees) "
                 "VALUES (?, ?, ?)",
                 (maintenant(), source, json.dumps(donnees)))
    except sqlite3.Error as erreur:
        print(f"[SQLite] {erreur}")


def envoyer(donnees):
    requete = urllib.request.Request(
        f"{CLOUD_URL}/api/mesures",
        data=donnees.encode("utf-8"),
        headers={"Content-Type": "application/json", "X-API-Key": CLE_API},
        method="POST")
    # 90 s : le serveur gratuit peut mettre du temps a se reveiller
    with urllib.request.urlopen(requete, timeout=90) as reponse:
        return json.load(reponse)


def envoyer_en_attente():
    lignes = executer("SELECT id, donnees FROM mesures WHERE envoi = 1 "
                      "ORDER BY id LIMIT 20")
    for numero, donnees in lignes:
        try:
            resultat = envoyer(donnees)
        except urllib.error.HTTPError as erreur:
            if erreur.code == 422:        # mesure refusee : on ne bloque pas
                executer("UPDATE mesures SET envoi = 3 WHERE id = ?", (numero,))
                continue
            print(f"[CLOUD] Erreur HTTP {erreur.code} "
                  "(401 = verifier CLE_API)")
            return
        except (OSError, ValueError) as erreur:
            print(f"[CLOUD] Injoignable, mesures conservees : {erreur}")
            return
        executer("UPDATE mesures SET envoi = 2 WHERE id = ?", (numero,))
        print(f"[CLOUD] Mesure {numero} envoyee | Edge={resultat['decision_edge']}"
              f" Cloud={resultat['decision_cloud']}")


def boucle():
    while True:
        try:
            envoyer_en_attente()
        except Exception as erreur:       # le thread ne doit pas s'arreter
            print(f"[CLOUD] {erreur}")
        time.sleep(INTERVALLE_CLOUD_S)


def demarrer():
    creer_tables()
    if not CLE_API:
        print("[CLOUD] Attention : variable CLE_API non definie.")
    threading.Thread(target=boucle, daemon=True).start()
