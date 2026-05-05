//package utils;
package com.iti.boitiersystemservice.utils;
import android.util.Log;


import org.eclipse.paho.client.mqttv3.IMqttDeliveryToken;
import org.eclipse.paho.client.mqttv3.MqttCallback;
import org.eclipse.paho.client.mqttv3.MqttClient;
import org.eclipse.paho.client.mqttv3.MqttConnectOptions;
import org.eclipse.paho.client.mqttv3.MqttMessage;
import org.eclipse.paho.client.mqttv3.persist.MemoryPersistence;
import org.json.JSONObject;

import java.nio.charset.StandardCharsets;

public class MqttHelper {
    private static final String broker= "tcp://51.83.40.138:1883";
    private static final String clientId= MqttClient.generateClientId();
    public static String deviceMac = "";
    public static String deviceSn = "";
    public static String deviceManufacturer = "";
    public static int deviceBattery = 0;
    public static void sendMqtt(JSONObject jsonPayload) {
        new Thread(() -> {
            try {
                // 1. Paramètres (Utilisation de votre IP qui fonctionne en TCP)
                //String broker = "tcp://51.83.40.138:1883";
                //String clientId = MqttClient.generateClientId();
                String topic = "test/topic/medical";

                MqttClient client = new MqttClient(broker, clientId, new MemoryPersistence());
                MqttConnectOptions options = new MqttConnectOptions();
                options.setCleanSession(true);
                options.setConnectionTimeout(5);

                // 2. Définition du Callback (AVANT la connexion)
                client.setCallback(new MqttCallback() {
                    @Override
                    public void connectionLost(Throwable cause) {
                        Log.e("MQTT", "Connexion perdue : " + (cause != null ? cause.getMessage() : "Inconnue"));
                    }

                    @Override
                    public void messageArrived(String topic, MqttMessage message) {
                        // Reçu si vous êtes abonné (subscribe)
                        String content = new String(message.getPayload());
                        Log.d("MQTT", "Message reçu sur " + topic + " : " + content);
                    }

                    @Override
                    public void deliveryComplete(IMqttDeliveryToken token) {
                        // C'est ici qu'on confirme que l'envoi est réussi
                        Log.d("MQTT", "Livraison terminée avec succès !");
                       /* runOnUiThread(() -> {
                            getBinding().btScan.setText("Scan TTT");
                        });*/
                    }
                });

                // 3. Connexion et Exécution
                Log.d("MQTT", "Connexion au broker...");
                client.connect(options);

                if (client.isConnected()) {
                    // Création du message JSONint temperature, int black, int environment, int voltage


                    //MqttMessage message = new MqttMessage(jsonPayload.toString().getBytes());
                    MqttMessage message = new MqttMessage(jsonPayload.toString().getBytes(StandardCharsets.UTF_8));
                    message.setQos(1); // On utilise QoS 1 pour déclencher deliveryComplete

                    client.publish(topic, message);

                    // On attend un court instant avant de fermer pour laisser le temps au callback
                    // Ou on laisse la connexion ouverte selon votre besoin
                    Thread.sleep(1000);
                    client.disconnect();
                    client.close();
                }

            } catch (Exception e) {
                Log.e("MQTT_DEBUG", "Erreur fatale", e);

                // On extrait la cause réelle (ex: Connection Refused, Timeout, etc.)
                String cause = (e.getCause() != null) ? e.getCause().getMessage() : e.getMessage();

              /*  runOnUiThread(() -> {
                    // Cela affichera l'erreur précise sur votre bouton !
                    getBinding().btScan.setText(cause + "Erreur : ");
                });*/
            }
        }).start();
    }



}