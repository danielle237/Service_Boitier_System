package com.iti.boitiersystemservice.utils;

import android.util.Log;
import org.eclipse.paho.client.mqttv3.IMqttDeliveryToken;
import org.eclipse.paho.client.mqttv3.MqttCallback;
import org.eclipse.paho.client.mqttv3.MqttClient;
import org.eclipse.paho.client.mqttv3.MqttConnectOptions;
import org.eclipse.paho.client.mqttv3.MqttException;
import org.eclipse.paho.client.mqttv3.MqttMessage;
import org.eclipse.paho.client.mqttv3.persist.MemoryPersistence;
import org.json.JSONObject;
import java.nio.charset.StandardCharsets;

public class Mqttreset {
    private static final String TAG = "MQTT_RESET";
    private static final String broker = "tcp://51.83.40.138:1883";
    private static final String USERNAME = "ITI";
    private static final String PASSWORD = "210367@TunisTTTTTTT";

    /**
     * Vide (Reset) un topic sur le broker en envoyant un message vide avec Retain=true.
     * C'est ce qui permet au boîtier de ne pas relancer l'app en boucle au redémarrage.
     */
    public static void clearRetainedTopic(String targetTopic) {
        new Thread(() -> {
            try {
                String clientId = MqttClient.generateClientId();
                MqttClient client = new MqttClient(broker, clientId, new MemoryPersistence());
                MqttConnectOptions options = new MqttConnectOptions();
                options.setCleanSession(true);
                options.setUserName(USERNAME);
                options.setPassword(PASSWORD.toCharArray());
                options.setConnectionTimeout(10);

                Log.d(TAG, "🧹 Tentative de nettoyage du topic : " + targetTopic);
                client.connect(options);

                if (client.isConnected()) {
                    // Pour effacer un message retenu, on envoie un payload vide (byte[0])
                    // avec le flag Retained à TRUE.
                    MqttMessage nullMsg = new MqttMessage(new byte[0]);
                    nullMsg.setRetained(true);
                    nullMsg.setQos(1);

                    client.publish(targetTopic, nullMsg);
                    Log.i(TAG, "✅ Topic vidé avec succès : " + targetTopic);

                    Thread.sleep(500); // Petit délai pour assurer l'envoi
                    client.disconnect();
                    client.close();
                }
            } catch (Exception e) {
                Log.e(TAG, "❌ Erreur lors du reset du topic : " + e.getMessage());
            }
        }).start();
    }

    /**
     * Envoi standard d'un message JSON sur un topic spécifique
     */
    public static void sendMqtt(String topic, JSONObject jsonPayload) {
        new Thread(() -> {
            try {
                String clientId = MqttClient.generateClientId();
                MqttClient client = new MqttClient(broker, clientId, new MemoryPersistence());
                MqttConnectOptions options = new MqttConnectOptions();
                options.setCleanSession(true);
                options.setUserName(USERNAME);
                options.setPassword(PASSWORD.toCharArray());

                client.setCallback(new MqttCallback() {
                    @Override
                    public void connectionLost(Throwable cause) {
                        Log.e(TAG, "Connexion perdue");
                    }

                    @Override
                    public void messageArrived(String topic, MqttMessage message) {}

                    @Override
                    public void deliveryComplete(IMqttDeliveryToken token) {
                        Log.d(TAG, "Message envoyé au broker !");
                    }
                });

                client.connect(options);

                if (client.isConnected()) {
                    MqttMessage message = new MqttMessage(jsonPayload.toString().getBytes(StandardCharsets.UTF_8));
                    message.setQos(1);
                    // Si tu veux que ce statut soit lu par le dashboard même s'il est hors ligne,
                    // tu peux mettre setRetained(true) ici aussi.
                    client.publish(topic, message);

                    Thread.sleep(1000);
                    client.disconnect();
                    client.close();
                }
            } catch (Exception e) {
                Log.e(TAG, "Erreur envoi", e);
            }
        }).start();
    }
}