package com.iti.boitiersystemservice.utils;

import android.util.Log;

import org.json.JSONObject;

/**
 * Helper de publication MQTT.
 *
 * ⚠️ HISTORIQUE : la version précédente créait UNE NOUVELLE connexion TCP MQTT
 * pour CHAQUE message (handshake + login + publish + disconnect + close + sleep 500 ms).
 * Avec un heartbeat toutes les 60 s + chaque commande utilisateur, on se retrouvait :
 *   - avec des dizaines/centaines de connexions ouvertes côté broker
 *   - avec un single-thread executor saturé (chaque tâche dormait 500 ms)
 *   - avec un service qui finissait par afficher "Application ne répond pas, patientez"
 *
 * Nouvelle version : on délègue à MqttManager.publish() qui réutilise la
 * connexion persistante déjà gérée (avec reconnect automatique Paho).
 * Ce fichier est conservé pour ne pas casser les appels existants
 * (sendMqtt(json, topic) reste l'API publique).
 */
public class MqttHelper {
    private static final String TAG_HELPER = "MqttHelper";

    // Champs publics conservés pour compatibilité avec d'éventuels appelants externes.
    public static String deviceMac = "";
    public static String deviceSn = "";
    public static String deviceManufacturer = "";
    public static int deviceBattery = 0;

    public static void sendMqtt(final JSONObject jsonPayload, final String TOPI) {
        if (jsonPayload == null || TOPI == null || TOPI.isEmpty()) {
            Log.w(TAG_HELPER, "sendMqtt ignoré : payload ou topic invalide");
            return;
        }
        try {
            // Délégation à la connexion persistante (non bloquant)
            MqttManager.publish(TOPI, jsonPayload.toString());
        } catch (Throwable t) {
            // Filet de sécurité ultime : aucune erreur de publication ne doit
            // pouvoir tuer le service.
            Log.e(TAG_HELPER, "Erreur sendMqtt (non fatal) : " + t.getMessage());
        }
    }
}
