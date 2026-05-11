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

    // Liste des topics auxquels on doit être abonné (sert pour le resubscribe forcé).
    // Recalculée à chaque init() pour suivre l'IP courante de la box.
    private static volatile String[] currentSubscriptions = new String[0];

    // Timestamp (System.currentTimeMillis) du DERNIER message reçu par
    // messageArrived(). Sert au watchdog côté MainSystemService pour détecter
    // les connexions "half-open" (Paho croit être connecté, mais le broker ne
    // nous livre plus rien).
    private static volatile long lastInboundAt = System.currentTimeMillis();

    // Préfixe interne utilisé pour les self-pings : ces messages ne doivent PAS
    // être transmis au listener métier, juste mettre à jour lastInboundAt.
    public static final String SELF_PING_PREFIX = "__BOITIER_SELF_PING__:";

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
                                // Au moment du connectComplete on considère que la voie
                                // descendante est "vivante" (on vient d'accepter le CONNACK).
                                lastInboundAt = System.currentTimeMillis();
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

                                    // ⚠️ TRÈS IMPORTANT : on MAJ lastInboundAt pour TOUS les
                                    // messages, AVANT toute autre logique. Si la suite plante,
                                    // au moins le watchdog saura que la voie subscribe vit.
                                    lastInboundAt = System.currentTimeMillis();

                                    // Self-ping : on l'avale, on ne le remonte pas au listener
                                    // métier (sinon le switch traiterCommandeMqtt logge "Commande
                                    // non reconnue" toutes les minutes pour rien).
                                    if (payload.startsWith(SELF_PING_PREFIX)) {
                                        Log.d(TAG, "💓 Self-ping reçu (subscriber OK) sur "
                                                + topic);
                                        return;
                                    }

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

    /**
     * Méthode d'abonnement avec retry.
     *
     * ⚠️ HISTORIQUE : avant, si subscribe() levait une MqttException juste après
     * un connectComplete (cas observé : reconnection auto Paho qui acquitte le
     * CONNACK mais dont le canal SUBSCRIBE n'est pas encore prêt), on partait
     * définitivement sans abonnement. Résultat : le heartbeat continuait à
     * publier (sortant OK) mais on ne recevait plus AUCUNE commande (entrant KO).
     *
     * Ici on retente 3 fois avec un délai croissant. Si on échoue quand même,
     * on déclenche un forceReconnect complet, ce qui re-stabilisera le client.
     */
    private static void subscribeToTopics(String myIp, String myMac) {
        List<String> topics = new ArrayList<>();
        topics.add(TOPIC_ALL);
        if (myIp != null && !myIp.equals("Indisponible")) {
            topics.add("maison/ip/" + myIp);
        }
        if (myMac != null && !myMac.isEmpty()) {
            topics.add("maison/mac/" + myMac);
        }
        // On utilise un topic dédié pour le self-ping watchdog. Ainsi
        // un publish sur ce topic nous revient en tant que message inbound,
        // ce qui prouve que la voie SUBSCRIBE est bien vivante côté broker.
        if (myIp != null && !myIp.equals("Indisponible")) {
            topics.add("maison/selfping/" + myIp);
        }

        String[] topicArray = topics.toArray(new String[0]);
        currentSubscriptions = topicArray;

        for (int i = 1; i <= 3; i++) {
            try {
                MqttClient localClient;
                synchronized (lock) {
                    localClient = client;
                }
                if (localClient == null || !localClient.isConnected()) {
                    Log.w(TAG, "subscribe : client non connecté à la tentative #" + i);
                } else {
                    // QoS 1 explicite pour éviter qu'un message soit perdu si la
                    // connexion vacille au moment de la livraison.
                    int[] qos = new int[topicArray.length];
                    for (int j = 0; j < qos.length; j++) qos[j] = 1;
                    localClient.subscribe(topicArray, qos);
                    Log.i(TAG, "🔔 Abonnements OK (tentative #" + i + ") : " + topics);
                    return; // succès
                }
            } catch (Throwable e) {
                Log.e(TAG, "❌ Subscribe tentative #" + i + " : "
                        + e.getClass().getSimpleName() + " - " + e.getMessage());
            }
            try {
                Thread.sleep(1000L * i);
            } catch (InterruptedException ie) {
                Thread.currentThread().interrupt();
                return;
            }
        }
        // 3 échecs consécutifs → la session MQTT est probablement zombie.
        Log.e(TAG, "💀 Subscribe a échoué 3 fois. Déclenchement d'un forceReconnect.");
        forceReconnect();
    }

    /**
     * Renvoie le nombre de millisecondes depuis la dernière fois qu'un message
     * MQTT (commande métier, retained, ou self-ping) est arrivé via messageArrived.
     *
     * Le watchdog de MainSystemService s'en sert pour détecter le cas
     * "publish marche mais subscribe est mort" — Paho dit isConnected()=true,
     * mais aucun message n'arrive depuis X minutes.
     */
    public static long getMillisSinceLastInbound() {
        return System.currentTimeMillis() - lastInboundAt;
    }

    /**
     * Publie un self-ping sur maison/selfping/<myIp>. Comme on est abonné à ce
     * topic, le broker doit nous le renvoyer en moins d'une seconde si la voie
     * SUBSCRIBE est vraiment vivante.
     *
     * Si après plusieurs cycles aucun ping n'est revenu (lastInboundAt n'a pas
     * bougé), c'est que la connexion est "half-open" → le watchdog appellera
     * forceReconnect().
     */
    public static void selfPing() {
        try {
            String myIp = getLanIp();
            if (myIp == null || myIp.equals("Indisponible")) return;
            String topic = "maison/selfping/" + myIp;
            String payload = SELF_PING_PREFIX + System.currentTimeMillis();
            publish(topic, payload);
        } catch (Throwable t) {
            Log.e(TAG, "selfPing : " + t.getMessage());
        }
    }

    /**
     * Force une reconnexion COMPLÈTE :
     *   - disconnectForcibly (n'attend pas, n'envoie pas de DISCONNECT propre)
     *   - close (libère les sockets)
     *   - relance init() en tâche de fond
     *
     * À appeler quand on a la preuve que la session est zombie (publish OK
     * mais subscribe mort, ou subscribe a planté 3 fois de suite).
     */
    public static void forceReconnect() {
        try {
            Log.w(TAG, "🔁 forceReconnect : destruction du client en cours...");
            synchronized (lock) {
                if (client != null) {
                    try { client.disconnectForcibly(0, 0); } catch (Throwable ignored) {}
                    try { client.close();                   } catch (Throwable ignored) {}
                    client = null;
                }
            }
        } catch (Throwable t) {
            Log.e(TAG, "forceReconnect (close) : " + t.getMessage());
        }
        try {
            // Lancement d'une nouvelle init dans un thread daemon : ne pas
            // appeler depuis le thread Paho qui détient peut-être un lock.
            Thread t = new Thread(() -> {
                if (appContext != null) {
                    init(appContext);
                }
            }, "MqttManager-forceReconnect");
            t.setDaemon(true);
            t.start();
        } catch (Throwable t) {
            Log.e(TAG, "forceReconnect (init) : " + t.getMessage());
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