package com.iti.boitiersystemservice.utils;

import android.content.Context;
import android.util.Log;

import org.eclipse.paho.client.mqttv3.IMqttDeliveryToken;
import org.eclipse.paho.client.mqttv3.MqttCallback;
import org.eclipse.paho.client.mqttv3.MqttClient;
import org.eclipse.paho.client.mqttv3.MqttConnectOptions;
import org.eclipse.paho.client.mqttv3.MqttException;
import org.eclipse.paho.client.mqttv3.MqttMessage;
import org.eclipse.paho.client.mqttv3.persist.MemoryPersistence;

public class MqttManager2 {
    private static final String USERNAME = "ITI";
    private static final String PASSWORD = "210367@TunisTTTTTTT";
    private static final String TAG = "MqttManager";
    private static final String broker = "tcp://51.83.40.138:1883";
    private static final String clientId = MqttClient.generateClientId() + "_sub";
    private static final String TOPIC_RECEIVE = "maison/android/actions";

    private static MqttClient client;
    private static MqttMessageListener messageListener;

    // L'interface pour communiquer avec le MainActivity
    public interface MqttMessageListener {
        void onMessageReceived(String topic, String message);
    }

    public static void setListener(MqttMessageListener listener) {
        messageListener = listener;
    }

    public static void init(Context context) {
        new Thread(() -> {
            try {
                if (client != null && client.isConnected()) return;

                client = new MqttClient(broker, clientId, new MemoryPersistence());
                MqttConnectOptions options = new MqttConnectOptions();
                options.setAutomaticReconnect(true);
                options.setCleanSession(true);
                //options.setUserName(USERNAME);
                //options.setPassword(PASSWORD.toCharArray());
                client.setCallback(new MqttCallback() {
                    @Override
                    public void connectionLost(Throwable cause) { Log.e(TAG, "Connexion perdue"); }

                    @Override
                    public void messageArrived(String topic, MqttMessage message) {
                        String payload = new String(message.getPayload());
                        if (messageListener != null) {
                            messageListener.onMessageReceived(topic, payload);
                        }
                    }

                    @Override
                    public void deliveryComplete(IMqttDeliveryToken token) {}
                });

                client.connect(options);
                client.subscribe(TOPIC_RECEIVE, 1);
                Log.d(TAG, "Subscriber connecté sur2 : " + TOPIC_RECEIVE);
            } catch (MqttException e) {
                Log.e(TAG, "Erreur Subscriber", e);
            }
        }).start();
    }
}