package com.iti.boitiersystemservice.utils;

import android.content.Context;
import android.provider.Settings;
import android.util.Log;
import org.eclipse.paho.client.mqttv3.*;
import org.eclipse.paho.client.mqttv3.persist.MemoryPersistence;

import java.io.BufferedReader;
import java.io.File;
import java.io.FileInputStream;
import java.io.InputStreamReader;
import java.net.InetAddress;
import java.net.NetworkInterface;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

public class MqttManager {
    private static final String TAG = "MqttManager";
    private static final String BROKER = "tcp://51.83.40.138:1883";
    private static final String USERNAME = "ITI";
    private static final String PASSWORD = "210367@TunisTTTTTTT";
    private static final String TOPIC_ALL = "maison/android/actions";

    // Délais de reconnexion (backoff exponentiel borné)
    private static final long RECONNECT_BASE_MS = 5_000L;     // 5 s
    private static final long RECONNECT_MAX_MS  = 60_000L;    // 1 min

    private static MqttClient client;
    private static MqttMessageListener messageListener;
    private static final Object lock = new Object(); // Pour éviter les connexions simultanées
    private static volatile boolean isInitializing = false;
    // Référence sur l'app context pour pouvoir relancer une init depuis le watchdog,
    // sans risque de fuite (on stocke uniquement le getApplicationContext()).
    private static volatile Context appContext;

    public interface MqttMessageListener {
        void onMessageReceived(String topic, String message);
    }

    public static void setListener(MqttMessageListener listener) {
        messageListener = listener;
    }

    /**
     * Renvoie true si le client Paho est instancié ET connecté au broker.
     * Utilisé par le watchdog dans MainSystemService pour décider d'une réinit.
     */
    public static boolean isConnected() {
        try {
            MqttClient localClient;
            synchronized (lock) {
                localClient = client;
            }
            return localClient != null && localClient.isConnected();
        } catch (Throwable t) {
            return false;
        }
    }

    public static void init(final Context context) {
        if (context != null) {
            appContext = context.getApplicationContext();
        }
        synchronized (lock) {
            if (isInitializing) {
                Log.w(TAG, "⚠️ Initialisation déjà en cours, appel ignoré.");
                return;
            }
            if (client != null && client.isConnected()) {
                Log.i(TAG, "✅ Déjà connecté au broker.");
                return;
            }
            isInitializing = true;
        }

        Thread initThread = new Thread(() -> {
            int attempt = 0;
            try {
                // Identification unique du client (calculée une seule fois)
                String myMac = getRobustMacAddress(appContext);
                String myIp = getLanIp();
                String mySerial = getSerialNumber();

                String cleanMac = myMac.replace(":", "").replace("N/A", "NOMAC").trim();
                String cleanSerial = mySerial.replace(" ", "").trim();
                String cleanIp = myIp.replace(".", "").replace("Indisponible", "0").trim();

                final String clientId = "W2D_" + cleanMac + "_" + cleanSerial + "_" + cleanIp + "_sub";

                // Boucle de connexion : on ne sort QUE quand la première connexion
                // a réussi (Paho prendra ensuite le relais avec setAutomaticReconnect).
                while (true) {
                    attempt++;
                    try {
                        // Reconstruction du client à chaque tentative pour repartir propre
                        synchronized (lock) {
                            if (client != null) {
                                try { client.disconnectForcibly(0, 0); } catch (Throwable ignored) {}
                                try { client.close();                   } catch (Throwable ignored) {}
                            }
                            client = new MqttClient(BROKER, clientId, new MemoryPersistence());
                        }

                        MqttConnectOptions options = new MqttConnectOptions();
                        options.setAutomaticReconnect(true);   // Reconnect géré par Paho
                        options.setCleanSession(true);
                        options.setUserName(USERNAME);
                        options.setPassword(PASSWORD.toCharArray());
                        options.setConnectionTimeout(15);      // 15 s avant timeout TCP
                        options.setKeepAliveInterval(45);      // 45 s : assez long pour ne
                                                               // pas saturer en data, assez
                                                               // court pour détecter une coupure.
                        options.setMaxInflight(20);

                        // LWT : si le boîtier crashe ou perd le réseau, le broker
                        // publie automatiquement "OFFLINE" sur ce topic au bout du
                        // keepAlive. Le dashboard sait ainsi qu'on n'est plus là.
                        try {
                            String lwtTopic = "maison/heartbeat/" + (myIp != null ? myIp : "unknown");
                            String lwtPayload = "{\"status\":\"OFFLINE\",\"reason\":\"LWT\"}";
                            options.setWill(lwtTopic,
                                    lwtPayload.getBytes(java.nio.charset.StandardCharsets.UTF_8),
                                    1, false);
                        } catch (Throwable ignored) {}

                        // MqttCallbackExtended indispensable pour le setAutomaticReconnect
                        client.setCallback(new MqttCallbackExtended() {
                            @Override
                            public void connectComplete(boolean reconnect, String serverURI) {
                                Log.i(TAG, "🚀 Connexion établie (Reconnexion: " + reconnect + ")");
                                // Réabonnement systématique pour ne pas perdre les topics
                                subscribeToTopics(myIp, myMac);
                            }

                            @Override
                            public void connectionLost(Throwable cause) {
                                Log.e(TAG, "❌ Connexion MQTT perdue : "
                                        + (cause != null ? cause.getMessage() : "Raison inconnue"));
                                // On ne fait RIEN ici : Paho a setAutomaticReconnect=true
                                // et tentera de reconnecter tout seul. En complément, le
                                // watchdog dans MainSystemService relancera init() si
                                // au bout de plusieurs cycles on est toujours déconnecté.
                            }

                            @Override
                            public void messageArrived(String topic, MqttMessage message) {
                                try {
                                    if (message == null || message.getPayload() == null) return;
                                    String payload = new String(message.getPayload());
                                    if (payload.trim().isEmpty()) return;

                                    Log.d(TAG, "📩 Message reçu sur [" + topic + "] : " + payload);

                                    MqttMessageListener listener = messageListener;
                                    if (listener != null) {
                                        listener.onMessageReceived(topic, payload);
                                    }
                                } catch (Throwable e) {
                                    // Aucune exception ne doit faire tomber le client Paho
                                    Log.e(TAG, "Erreur lors de la réception du message : "
                                            + e.getMessage());
                                }
                            }

                            @Override
                            public void deliveryComplete(IMqttDeliveryToken token) {}
                        });

                        Log.d(TAG, "Tentative #" + attempt + " de connexion au broker...");
                        client.connect(options);
                        Log.i(TAG, "✅ Connecté au broker MQTT à la tentative #" + attempt);
                        return; // succès, on sort de la boucle init
                    } catch (Throwable e) {
                        long backoff = Math.min(RECONNECT_MAX_MS,
                                RECONNECT_BASE_MS * (long) Math.min(8, attempt));
                        Log.e(TAG, "❌ Tentative #" + attempt + " échouée ("
                                + e.getClass().getSimpleName() + " : " + e.getMessage()
                                + "). Nouvelle tentative dans " + (backoff / 1000) + " s.");
                        try {
                            Thread.sleep(backoff);
                        } catch (InterruptedException ie) {
                            Thread.currentThread().interrupt();
                            return;
                        }
                    }
                }
            } finally {
                synchronized (lock) {
                    isInitializing = false;
                }
            }
        }, "MqttManager-init");
        initThread.setDaemon(true);
        initThread.start();
    }

    // Méthode d'abonnement isolée et sécurisée
    private static void subscribeToTopics(String myIp, String myMac) {
        try {
            if (client != null && client.isConnected()) {
                List<String> topics = new ArrayList<>();
                topics.add(TOPIC_ALL);
                if (myIp != null && !myIp.equals("Indisponible")) {
                    topics.add("maison/ip/" + myIp);
                }
                topics.add("maison/mac/" + myMac);

                client.subscribe(topics.toArray(new String[0]));
                Log.i(TAG, "🔔 Abonnements enregistrés avec succès : " + topics);
            }
        } catch (MqttException e) {
            Log.e(TAG, "❌ Erreur lors de la création des abonnements : " + e.getMessage());
        }
    }

    /**
     * Publication NON-BLOQUANTE qui réutilise la connexion MQTT persistante.
     *
     * Avant, MqttHelper.sendMqtt ouvrait une nouvelle connexion TCP par message
     * (heartbeat toutes les 60 s, plus chaque commande) → handshake/login/disconnect
     * en boucle, file d'attente qui s'allonge si le réseau est lent, et finalement
     * le service paraît "bloqué" → ANR "Application ne répond pas".
     *
     * Ici on délègue au client déjà connecté. Si le client n'est pas prêt,
     * on log et on abandonne ce message (un nouveau message sera envoyé au
     * prochain cycle de heartbeat).
     */
    public static void publish(final String topic, final String payload) {
        if (topic == null || topic.isEmpty() || payload == null) return;
        publishExecutor.execute(() -> {
            try {
                MqttClient localClient;
                synchronized (lock) {
                    localClient = client;
                }
                if (localClient == null || !localClient.isConnected()) {
                    Log.w(TAG, "⚠️ Publish ignoré : client MQTT non connecté (topic=" + topic + ")");
                    return;
                }
                MqttMessage msg = new MqttMessage(payload.getBytes(java.nio.charset.StandardCharsets.UTF_8));
                msg.setQos(1);
                localClient.publish(topic, msg);
            } catch (Throwable t) {
                // On capture Throwable pour ne JAMAIS laisser remonter une exception
                // qui pourrait tuer le service.
                Log.e(TAG, "❌ Erreur publish (non fatal) : " + t.getMessage());
            }
        });
    }

    // Executor unique pour sérialiser les publications sortantes (pas de pic de threads).
    private static final java.util.concurrent.ExecutorService publishExecutor =
            java.util.concurrent.Executors.newSingleThreadExecutor(r -> {
                Thread t = new Thread(r, "MqttManager-publisher");
                t.setDaemon(true);
                return t;
            });

    // Vidage de topic sécurisé contre les NullPointerExceptions
    public static void clearTopic(String targetTopic) {
        try {
            MqttClient localClient;
            synchronized (lock) {
                localClient = client;
            }
            if (localClient != null && localClient.isConnected()) {
                MqttMessage nullMsg = new MqttMessage(new byte[0]);
                nullMsg.setRetained(true);
                nullMsg.setQos(1);
                localClient.publish(targetTopic, nullMsg);
                Log.i(TAG, "🧹 Topic vidé sur le broker : " + targetTopic);
            } else {
                Log.w(TAG, "⚠️ Impossible de vider le topic : client déconnecté.");
            }
        } catch (MqttException e) {
            Log.e(TAG, "Erreur lors du vidage du topic : " + e.getMessage());
        }
    }

    // --- IDENTIFICATION MATÉRIELLE ---

    private static String getRobustMacAddress(Context context) {
        String id = getPropMac();
        if (isValid(id)) return id;
        id = getJavaMac();
        if (isValid(id)) return id;
        id = getFileMac();
        if (isValid(id)) return id;
        id = Settings.Secure.getString(context.getContentResolver(), Settings.Secure.ANDROID_ID);
        return (id != null) ? "AID-" + id.toUpperCase() : "N/A";
    }

    private static boolean isValid(String mac) {
        return mac != null && !mac.isEmpty() && !mac.equals("N/A") && !mac.equals("02:00:00:00:00:00");
    }

    private static String getPropMac() {
        try {
            Process p = Runtime.getRuntime().exec("getprop ro.boot.mac");
            BufferedReader r = new BufferedReader(new InputStreamReader(p.getInputStream()));
            String line = r.readLine();
            r.close();
            return (line != null) ? line.trim().toUpperCase() : "N/A";
        } catch (Exception e) { return "N/A"; }
    }

    private static String getJavaMac() {
        try {
            List<NetworkInterface> all = Collections.list(NetworkInterface.getNetworkInterfaces());
            for (NetworkInterface nif : all) {
                if (!nif.getName().equalsIgnoreCase("eth0") && !nif.getName().equalsIgnoreCase("wlan0")) continue;
                byte[] macBytes = nif.getHardwareAddress();
                if (macBytes == null) continue;
                StringBuilder res = new StringBuilder();
                for (byte b : macBytes) res.append(String.format("%02X:", b));
                return res.deleteCharAt(res.length()-1).toString();
            }
        } catch (Exception e) {}
        return "N/A";
    }

    private static String getFileMac() {
        try {
            File f = new File("/sys/class/net/eth0/address");
            if (!f.exists()) f = new File("/sys/class/net/wlan0/address");
            if (f.exists()) {
                BufferedReader br = new BufferedReader(new InputStreamReader(new FileInputStream(f)));
                String line = br.readLine();
                br.close();
                return (line != null) ? line.trim().toUpperCase() : "N/A";
            }
        } catch (Exception e) {}
        return "N/A";
    }

    private static String getSerialNumber() {
        String serial = "NOSERIAL";
        try {
            Process p = Runtime.getRuntime().exec("getprop ro.serialno");
            BufferedReader r = new BufferedReader(new InputStreamReader(p.getInputStream()));
            String line = r.readLine();
            if (line != null && !line.isEmpty()) serial = line.trim();
            r.close();
            if (serial.equals("NOSERIAL")) {
                p = Runtime.getRuntime().exec("getprop ro.boot.serialno");
                r = new BufferedReader(new InputStreamReader(p.getInputStream()));
                line = r.readLine();
                if (line != null && !line.isEmpty()) serial = line.trim();
                r.close();
            }
        } catch (Exception e) { serial = "ERROR"; }
        return serial.toUpperCase();
    }

    private static String getLanIp() {
        try {
            for (NetworkInterface intf : Collections.list(NetworkInterface.getNetworkInterfaces())) {
                for (InetAddress addr : Collections.list(intf.getInetAddresses())) {
                    if (!addr.isLoopbackAddress() && addr instanceof java.net.Inet4Address) {
                        return addr.getHostAddress();
                    }
                }
            }
        } catch (Exception ignored) {}
        return "Indisponible";
    }
}