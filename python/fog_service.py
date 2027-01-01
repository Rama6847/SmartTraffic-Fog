import json
import threading
import time
from collections import deque

import paho.mqtt.client as mqtt
import cloud_sync


# =========================================================
# 1. CONFIGURATION MQTT
# =========================================================

BROKER = "broker.emqx.io"
PORT = 1883

TOPIC_TELEMETRY = "m2i2a/equipe22/edge/carrefour01/telemetry"
TOPIC_ALERT_EDGE = "m2i2a/equipe22/edge/carrefour01/alert"
TOPIC_ALERT_FOG = "m2i2a/equipe22/fog/carrefour01/alert"
TOPIC_FOG_RESULTS = "m2i2a/equipe22/fog/carrefour01/results"
TOPIC_COMMAND = "m2i2a/equipe22/fog/carrefour01/cmd"


# =========================================================
# 2. PARAMETRES DE SURVEILLANCE
# =========================================================

DIRECTIONS = ["N", "S", "E", "O"]
GREEN_STATE = {"N": "NS_GREEN", "S": "NS_GREEN",
               "E": "EO_GREEN", "O": "EO_GREEN"}

MIN_DISTANCE_CM = 1.5
MAX_DISTANCE_CM = 400
DISTANCE_TOLERANCE_CM = 2

# Valeurs manquantes (null / direction absente)
MISSING_LIMIT = 3
RECOVERY_LIMIT = 5

# Capteur fige : nombre de verts complets sans variation
STUCK_GREENS = 3

# Panne intermittente (mettre 60 pour les tests)
INTERMITTENT_ERRORS = 5
INTERMITTENT_WINDOW_S = 600
INTERMITTENT_RECOVERY_S = 600

# Congestion : nombre de verts consecutifs sans que la voie se libere
CONGESTION_GREENS = 3

COMMUNICATION_TIMEOUT_SECONDS = 5


# =========================================================
# 3. VARIABLES DE SURVEILLANCE
# =========================================================

# Pannes detectees par le Fog : MANQUANTE, FIGE, INTERMITTENT
fog_faults = {d: set() for d in DIRECTIONS}
# Etat signale par l'Edge : OK, NO_ECHO, HORS_PLAGE
edge_status = {d: "OK" for d in DIRECTIONS}

missing_count = {d: 0 for d in DIRECTIONS}
valid_count = {d: 0 for d in DIRECTIONS}

stuck_ref = {d: None for d in DIRECTIONS}     # distance de reference
stuck_greens = {d: 0 for d in DIRECTIONS}
stuck_in_green = {d: False for d in DIRECTIONS}

error_total = {d: None for d in DIRECTIONS}   # dernier compteur recu
error_history = {d: deque() for d in DIRECTIONS}
last_error_time = {d: 0 for d in DIRECTIONS}

green_watch = {d: None for d in DIRECTIONS}   # suivi du vert en cours
congestion_count = {d: 0 for d in DIRECTIONS}
congested = set()
congestion_level = "AUCUNE"

previous_light = None
long_emergency = False

last_telemetry_time = None
last_command = (None, 0)
communication_state = "CONNECTED"
state_lock = threading.Lock()


# =========================================================
# 4. PUBLICATIONS
# =========================================================

def publish(topic, message):
    result = client.publish(
        topic, json.dumps(message, ensure_ascii=False), qos=1)
    if result.rc != mqtt.MQTT_ERR_SUCCESS:
        print(f"Erreur de publication sur {topic}")


def publish_fog_alert(alert_type, direction=None, description=""):
    message = {
        "device_id": "esp32-carrefour01",
        "timestamp": int(time.time()),
        "source": "FOG",
        "type": alert_type,
        "description": description,
    }
    if direction is not None:
        message["direction"] = direction
    publish(TOPIC_ALERT_FOG, message)
    cloud_sync.enregistrer_alerte("FOG", message)
    print(f"ALERTE FOG : {description}")


def publish_fog_result(result_type, details):
    publish(TOPIC_FOG_RESULTS, {
        "device_id": "esp32-carrefour01",
        "timestamp": int(time.time()),
        "source": "FOG",
        "type": result_type,
        "details": details,
    })


def send_edge_command(mode, reason):
    global last_command

    # La telemetrie met un moment a refleter le nouveau mode :
    # ne pas repeter la meme commande avant 3 s
    now = time.time()
    if last_command[0] == mode and now - last_command[1] < 3:
        return
    last_command = (mode, now)

    publish(TOPIC_COMMAND, {
        "command": "SET_MODE", "mode": mode, "reason": reason})
    print(f"[FOG -> EDGE] SET_MODE -> {mode} ({reason})")


# =========================================================
# 5. PANNES DETECTEES PAR LE FOG
# =========================================================

def set_fault(direction, fault, reason):
    if fault in fog_faults[direction]:
        return
    fog_faults[direction].add(fault)
    publish_fog_alert("SENSOR_FAILED", direction,
                      f"Capteur {direction} defaillant : {reason}")
    publish_fog_result("SENSOR_STATE_CHANGED", {
        "direction": direction, "new_state": "DEFAILLANT", "reason": reason})


def clear_fault(direction, fault, reason):
    if fault not in fog_faults[direction]:
        return
    fog_faults[direction].discard(fault)
    if fog_faults[direction]:
        return  # une autre panne reste active sur ce capteur
    publish_fog_alert("SENSOR_RECOVERED", direction,
                      f"Capteur {direction} retabli : {reason}")
    publish_fog_result("SENSOR_STATE_CHANGED", {
        "direction": direction, "new_state": "NORMAL", "reason": reason})


def update_edge_status(direction, status):
    """Panne vue par l'Edge : le Fog informe seulement, sans commande."""
    old = edge_status[direction]
    if status == old:
        return
    edge_status[direction] = status
    if status == "OK":
        publish_fog_alert("EDGE_SENSOR_RECOVERED", direction,
                          f"Capteur {direction} retabli (Edge)")
    else:
        publish_fog_alert(
            "EDGE_SENSOR_FAILED", direction,
            f"Capteur {direction} : {status}, verifier capteur et cablage")


# =========================================================
# 6. VALEURS MANQUANTES (null ou direction absente)
# =========================================================

def is_valid(value):
    return (not isinstance(value, bool)
            and isinstance(value, (int, float))
            and MIN_DISTANCE_CM <= value <= MAX_DISTANCE_CM)


def check_missing(direction, distance):
    if is_valid(distance):
        missing_count[direction] = 0
        valid_count[direction] += 1
        if valid_count[direction] >= RECOVERY_LIMIT:
            clear_fault(direction, "MANQUANTE", "mesures valides")
    else:
        valid_count[direction] = 0
        missing_count[direction] += 1
        if missing_count[direction] >= MISSING_LIMIT:
            set_fault(direction, "MANQUANTE", "mesure absente ou invalide")


# =========================================================
# 7. CAPTEUR FIGE
# =========================================================

def reset_stuck(direction):
    stuck_ref[direction] = None
    stuck_greens[direction] = 0
    stuck_in_green[direction] = False


def check_stuck(direction, distance, present, green_started, green_ended):
    ref = stuck_ref[direction]

    # La voie est libre ou la distance change : le capteur vit
    if (not present or ref is None
            or abs(distance - ref) > DISTANCE_TOLERANCE_CM):
        reset_stuck(direction)
        if present:
            stuck_ref[direction] = distance
        if ref is not None or not present:
            clear_fault(direction, "FIGE", "la distance a change")
        # Une distance nouvelle au debut d'un vert compte pour ce vert
        stuck_in_green[direction] = present and green_started
        return

    if green_started:
        stuck_in_green[direction] = True

    if green_ended and stuck_in_green[direction]:
        stuck_in_green[direction] = False
        stuck_greens[direction] += 1
        if stuck_greens[direction] >= STUCK_GREENS:
            set_fault(direction, "FIGE",
                      "distance inchangee (capteur fige ou vehicule arrete)")


# =========================================================
# 8. PANNE INTERMITTENTE
# =========================================================

def check_intermittent(direction, total, status, now):
    if not isinstance(total, int):
        return

    previous = error_total[direction]
    error_total[direction] = total

    # Les erreurs d'une panne continue sont deja traitees par l'Edge
    if previous is not None and total > previous and status == "OK":
        error_history[direction].append((now, total - previous))
        last_error_time[direction] = now

    history = error_history[direction]
    while history and now - history[0][0] > INTERMITTENT_WINDOW_S:
        history.popleft()

    if sum(count for _, count in history) >= INTERMITTENT_ERRORS:
        set_fault(direction, "INTERMITTENT", "erreurs repetees")

    if (status == "OK"
            and "INTERMITTENT" in fog_faults[direction]
            and now - last_error_time[direction] >= INTERMITTENT_RECOVERY_S):
        history.clear()
        clear_fault(direction, "INTERMITTENT", "plus d'erreur")


# =========================================================
# 9. CONGESTION (alerte seulement)
# =========================================================

def end_congestion(direction):
    if direction in congested:
        congested.discard(direction)
        publish_fog_alert("CONGESTION_ENDED", direction,
                          f"Fin de congestion sur {direction}")


def check_congestion(direction, distance, present, waiting,
                     green, green_started, green_ended):
    if green_started:
        green_watch[direction] = {"min": distance, "max": distance,
                                  "free": False}

    watch = green_watch[direction]

    if green:
        if not present:
            congestion_count[direction] = 0
            end_congestion(direction)
            if watch:
                watch["free"] = True
        elif watch:
            watch["min"] = min(watch["min"], distance)
            watch["max"] = max(watch["max"], distance)

    if green_ended and watch:
        green_watch[direction] = None
        moving = watch["max"] - watch["min"] > DISTANCE_TOLERANCE_CM

        if watch["free"] or not moving:
            congestion_count[direction] = 0
            return

        congestion_count[direction] += 1
        if (congestion_count[direction] >= CONGESTION_GREENS
                and direction not in congested):
            congested.add(direction)
            publish_fog_alert("PERSISTENT_CONGESTION", direction,
                              f"Congestion persistante sur {direction}")
            publish_fog_result("CONGESTION_DETECTED", {
                "direction": direction, "waiting_time_s": waiting})


CONGESTION_MESSAGES = {
    "AXE_NS_SATURE": "Axe NS sature : repartition du vert a verifier",
    "AXE_EO_SATURE": "Axe EO sature : repartition du vert a verifier",
    "CARREFOUR_SATURE": "Les deux axes satures : carrefour surcharge",
    "AUCUNE": "Plus de congestion",
}


def update_congestion_level():
    """Comparaison entre les axes, capteurs sains uniquement."""
    global congestion_level

    sound = {d for d in congested
             if edge_status[d] == "OK" and not fog_faults[d]}
    ns = bool(sound & {"N", "S"})
    eo = bool(sound & {"E", "O"})

    if ns and eo:
        level = "CARREFOUR_SATURE"
    elif ns:
        level = "AXE_NS_SATURE"
    elif eo:
        level = "AXE_EO_SATURE"
    else:
        level = "AUCUNE"

    if level != congestion_level:
        congestion_level = level
        description = CONGESTION_MESSAGES[level]
        publish_fog_alert("CONGESTION_LEVEL", description=description)
        publish_fog_result("CONGESTION_LEVEL", {
            "niveau": level, "interpretation": description})


# =========================================================
# 10. CHOIX DU MODE
# =========================================================

def update_mode(edge_mode):
    """AUTO <-> MANUAL selon les pannes Fog. WARNING n'est jamais ecrase."""
    has_fault = any(fog_faults.values())

    if has_fault and edge_mode == "AUTO":
        reason = ", ".join(
            f"{d}: {'+'.join(sorted(fog_faults[d]))}"
            for d in DIRECTIONS if fog_faults[d])
        send_edge_command("MANUAL", reason)
    elif not has_fault and edge_mode == "MANUAL":
        send_edge_command("AUTO", "plus de panne vue par le Fog")


# =========================================================
# 11. TRAITEMENT DE LA TELEMETRIE
# =========================================================

def as_dict(value):
    return value if isinstance(value, dict) else {}


def reset_phase_tracking():
    """Apres une coupure ou une urgence, le vert en cours est ignore."""
    global previous_light
    previous_light = None
    for d in DIRECTIONS:
        green_watch[d] = None
        stuck_in_green[d] = False


def process_telemetry(data):
    global last_telemetry_time, communication_state, previous_light

    if not isinstance(data, dict):
        return

    distances = as_dict(data.get("distances_cm"))
    waiting = as_dict(data.get("waiting_times_s"))
    presence = as_dict(data.get("vehicle_presence"))
    statuses = as_dict(data.get("capteurs"))
    errors = as_dict(data.get("erreurs"))
    light = data.get("etat_feux")
    emergency = data.get("urgence_active") is True
    now = time.time()

    with state_lock:
        last_telemetry_time = now

        if communication_state == "DISCONNECTED":
            communication_state = "CONNECTED"
            publish_fog_alert(
                "EDGE_COMMUNICATION_RECOVERED",
                description="Communication avec l'Edge retablie.")
            reset_phase_tracking()

        if emergency:
            reset_phase_tracking()

        for d in DIRECTIONS:
            status = statuses.get(d, "OK")
            distance = distances.get(d)
            update_edge_status(d, status)
            check_intermittent(d, errors.get(d), status, now)

            if status != "OK":
                # Panne geree par l'Edge : pas d'autre analyse
                missing_count[d] = 0
                valid_count[d] = 0
                reset_stuck(d)
                green_watch[d] = None
                congestion_count[d] = 0
                continue

            check_missing(d, distance)
            if not is_valid(distance) or emergency:
                continue

            present = presence.get(d) is True
            green = light == GREEN_STATE[d]
            known = previous_light is not None
            green_started = green and known and previous_light != light
            green_ended = (not green and previous_light == GREEN_STATE[d])

            check_stuck(d, distance, present, green_started, green_ended)

            if fog_faults[d]:
                green_watch[d] = None
                congestion_count[d] = 0
                continue

            check_congestion(d, distance, present, waiting.get(d),
                             green, green_started, green_ended)

        previous_light = None if emergency else light
        update_congestion_level()
        update_mode(data.get("mode"))

        # Etat des 4 capteurs a chaque message, pour le dashboard
        publish_fog_result("SENSOR_HEALTH", {
            d: sensor_summary(d) for d in DIRECTIONS})

        print("Capteurs : " + " | ".join(
            f"{d}={sensor_summary(d)}" for d in DIRECTIONS))


def sensor_summary(direction):
    if edge_status[direction] != "OK":
        return edge_status[direction] + " (Edge)"
    if fog_faults[direction]:
        return "+".join(sorted(fog_faults[direction]))
    return "OK"


# =========================================================
# 12. PERTE DE COMMUNICATION
# =========================================================

def check_communication():
    global communication_state

    with state_lock:
        if (last_telemetry_time is not None
                and communication_state == "CONNECTED"
                and time.time() - last_telemetry_time
                > COMMUNICATION_TIMEOUT_SECONDS):
            communication_state = "DISCONNECTED"
            publish_fog_alert(
                "EDGE_COMMUNICATION_LOST",
                description="Communication avec l'Edge interrompue.")


def communication_monitor():
    while True:
        time.sleep(1)
        check_communication()


# =========================================================
# 13. MQTT
# =========================================================

def on_connect(client, userdata, flags, reason_code, properties):
    if reason_code == 0:
        print("Connecte au broker MQTT Fog !")
        client.subscribe(TOPIC_TELEMETRY, qos=1)
        client.subscribe(TOPIC_ALERT_EDGE, qos=1)
    else:
        print(f"Echec de connexion MQTT : {reason_code}")


def process_edge_alert(data):
    global long_emergency
    print("\n=== ALERTE RECUE DE EDGE ===")
    print(json.dumps(data, indent=2, ensure_ascii=False))
    if not isinstance(data, dict):
        return
    if data.get("urgence_trop_longue"):
        long_emergency = True
    elif long_emergency:
        long_emergency = False
        print("Fin de l'urgence longue.")


def on_message(client, userdata, message):
    try:
        data = json.loads(message.payload.decode("utf-8"))
    except (json.JSONDecodeError, UnicodeDecodeError) as error:
        print(f"Message invalide : {error}")
        return

    if message.topic == TOPIC_TELEMETRY:
        if isinstance(data, dict):
          cloud_sync.enregistrer_mesure(data)
        process_telemetry(data)
    elif message.topic == TOPIC_ALERT_EDGE:
       cloud_sync.enregistrer_alerte("EDGE", data)
       process_edge_alert(data)


client = mqtt.Client(
    mqtt.CallbackAPIVersion.VERSION2,
    client_id="smarttraffic-fog-python")
client.on_connect = on_connect
client.on_message = on_message


if __name__ == "__main__":
    print("Demarrage du service Python Fog...")
    threading.Thread(target=communication_monitor, daemon=True).start()
    cloud_sync.demarrer()
    client.connect(BROKER, PORT, 60)
    client.loop_forever()
