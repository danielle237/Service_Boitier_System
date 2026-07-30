package com.iti.boitiersystemservice.utils;

import android.content.Context;
import android.os.Build;
import android.provider.Settings;
import android.text.TextUtils;
import android.util.Log;
import org.eclipse.paho.client.mqttv3.*;
import org.eclipse.paho.client.mqttv3.persist.MemoryPersistence;

import java.io.BufferedReader;
import java.io.File;
import java.io.FileInputStream;
import java.io.InputStreamReader;
import java.net.HttpURLConnection;
import java.net.InetAddress;
import java.net.NetworkInterface;
import java.net.URL;
import java.text.SimpleDateFormat;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Date;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

public class MqttManager {
    private static final String TAG = "MqttManager";
    private static final String BROKER = "tcp://51.83.40.138:1883";
    private static final String USERNAME = "tvclient";
    private static final String PASSWORD = "tvclient210367@Tunis";
    private static final String TOPIC_ALL = "maison/android/actions";

    private static final long RECONNECT_BASE_MS = 5_000L;     // 5 s
    private static final long RECONNECT_MAX_MS  = 60_000L;    // 1 min

    private static MqttClient client;
    private static MqttMessageListener messageListener;
    private static final Object lock = new Object();
    private static volatile boolean isInitializing = false;

    // 🐛 CORRECTIF "coupure internet longue = le service ne revient jamais" (branche V9_aziz) :
    // la boucle de reconnexion dans init() ne s'arrête jamais toute seule (voulu, pour
    // retenter indéfiniment) — mais si UN SEUL appel client.connect() reste bloqué
    // anormalement longtemps (comportement réseau incohérent après une coupure prolongée
    // sur certaines TV), isInitializing reste à `true` POUR TOUJOURS : plus aucune
    // tentative de reconnexion n'est possible, même quand internet revient, car init()
    // se contente d'ignorer les appels suivants tant que isInitializing==true.
    // On mémorise donc l'heure de début de la tentative en cours + le thread qui la fait,
    // pour pouvoir détecter/débloquer ce cas depuis forceResetIfStuck() ci-dessous.
    private static volatile long initStartedAtMs = 0L;
    private static volatile Thread currentInitThread = null;
    private static final long STUCK_INIT_TIMEOUT_MS = 2 * 60 * 1000L; // 2 min

    // ⚡ Indique si l'abonnement aux topics d'écoute est actuellement actif (Subscribed)
    private static volatile boolean isSubscribed = false;

    // 🐛 CORRECTIF "IP change = plus aucune commande reçue" (branche V9_aziz) :
    // le topic de commandes est nommé d'après l'IP locale ("maison/ip/<ip>"), souscrite
    // une seule fois à la connexion. Si le DHCP réattribue une IP différente sans que la
    // connexion TCP au broker ne tombe (donc sans connectionLost()/reconnexion auto), on
    // reste abonné à l'ANCIEN topic pour toujours. On mémorise ici l'IP réellement
    // souscrite pour pouvoir la comparer à l'IP courante (voir refreshSubscriptionIfIpChanged).
    private static volatile String subscribedIp = "";

    // Caches mémoire pour éviter de bloquer l'UI
    private static volatile String cachedMac = "";
    private static volatile String cachedSerial = "";
    private static volatile String cachedWanIp = "";
    private static volatile String cachedDeviceName = "";
    private static volatile Context appContext;

    // Executor unique pour sérialiser les publications sortantes (évite les pics de threads)
    private static final ExecutorService publishExecutor =
            Executors.newSingleThreadExecutor(r -> {
                Thread t = new Thread(r, "MqttManager-publisher");
                t.setDaemon(true);
                return t;
            });

    public interface MqttMessageListener {
        void onMessageReceived(String topic, String message);
    }

    public static void setListener(MqttMessageListener listener) {
        messageListener = listener;
    }

    /**
     * ⚡ Retourne true si le client est physiquement connecté au Broker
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

    /**
     * ⚡ NOUVEAU : Retourne l'état actuel de l'abonnement aux topics (Subscribed)
     */
    public static boolean isSubscribed() {
        return isConnected() && isSubscribed;
    }

    public static String getCachedMac() {
        return cachedMac.isEmpty() ? "N/A" : cachedMac;
    }

    public static String getCachedWanIp() {
        return cachedWanIp.isEmpty() ? "Récupération..." : cachedWanIp;
    }
    public static String getdevicename() {
        return cachedDeviceName.isEmpty() ? "Récupération..." : cachedDeviceName;
    }

    /**
     * Helper pour obtenir la date et l'heure actuelle de manière sécurisée (Thread-Safe)
     */
    private static String getCurrentDatetime() {
        SimpleDateFormat sdf = new SimpleDateFormat("yyyy-MM-dd HH:mm:ss", Locale.getDefault());
        return sdf.format(new Date());
    }

    public static void init(final Context context) {
        if (context != null) {
            appContext = context.getApplicationContext();
        }
        //String
                cachedDeviceName = getDeviceName(appContext);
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
            initStartedAtMs = System.currentTimeMillis(); // 🐛 voir forceResetIfStuck()
        }

        Thread initThread = new Thread(() -> {
            int attempt = 0;
            try {
                if (cachedMac.isEmpty()) {
                    cachedMac = getRobustMacAddress(appContext);
                }
                if (cachedSerial.isEmpty()) {
                    cachedSerial = getSerialNumberFromSystem();
                }

                // ⚡ RÉCUPÉRATION ROBUSTE ET ASYNCHRONE DE L'IP WAN
                if (cachedWanIp.isEmpty() || cachedWanIp.contains("Offline") || cachedWanIp.contains("Indisponible")) {
                    startWanIpFetchLoop();
                }

                String myMac = cachedMac;
                String myIp = getLanIp();
                String mySerial = cachedSerial;

                String cleanMac = myMac.replace(":", "").replace("N/A", "NOMAC").trim();
                String cleanSerial = mySerial.replace(" ", "").trim();
                String cleanIp = myIp.replace(".", "").replace("Indisponible", "0").trim();

                final String clientId = "W2D_" + cleanMac + "_" + cleanSerial + "_" + cleanIp + "_sub";

                // Topic de statut basé sur l'IP LAN
                final String statusTopic = "maison/status/" + myIp;

                while (true) {
                    attempt++;
                    try {
                        synchronized (lock) {
                            if (client != null) {
                                try { client.disconnectForcibly(0, 0); } catch (Throwable ignored) {}
                                try { client.close();                   } catch (Throwable ignored) {}
                            }
                            isSubscribed = false; // Reset de l'état d'écoute au démarrage de connexion
                            client = new MqttClient(BROKER, clientId, new MemoryPersistence());
                        }

                        MqttConnectOptions options = new MqttConnectOptions();
                        // 🐛 CORRECTIF "coupure modem = ne revient jamais tout seul" (branche
                        // V9_aziz) : automaticReconnect DÉSACTIVÉ. Avant, Paho tentait de
                        // reconnecter tout seul EN PARALLÈLE de notre propre watchdog qui,
                        // lui, détruit et recrée un client avec le MÊME clientId après une
                        // coupure prolongée. Deux connexions avec le même clientId côté
                        // broker s'éjectent mutuellement (le broker n'autorise qu'une session
                        // par clientId) → état confus qui ne se stabilisait jamais tout seul,
                        // et seul un vrai redémarrage du service (couper/rouvrir dans
                        // Accessibilité) repartait sur une base saine. Désormais, c'est NOUS
                        // qui gérons 100% de la reconnexion, de façon réactive et immédiate,
                        // voir connectionLost() plus bas.
                        options.setAutomaticReconnect(false);
                        options.setCleanSession(true);
                        options.setUserName(USERNAME);
                        options.setPassword(PASSWORD.toCharArray());
                        options.setConnectionTimeout(15);
                        options.setKeepAliveInterval(45);
                        options.setMaxInflight(20);

                        // Testament LWT avec date/heure dynamiquement générée à la connexion
                        String lwtPayload = "{"
                                + "\"status\":\"OFFLINE\","
                                + "\"event\":\"reboot_or_crash\","
                                + "\"ip_lan\":\"" + myIp + "\","
                                + "\"device_name\":\"" + cachedDeviceName + "\","
                                + "\"datetime\":\"" + getCurrentDatetime() + "\""
                                + "}";

                        options.setWill(
                                statusTopic,
                                lwtPayload.getBytes(java.nio.charset.StandardCharsets.UTF_8),
                                1,
                                true
                        );

                        client.setCallback(new MqttCallbackExtended() {
                            @Override
                            public void connectComplete(boolean reconnect, String serverURI) {
                                Log.i(TAG, "🚀 Connexion établie.");
                                subscribeToTopics(myIp, myMac);

                                if (reconnect) {
                                    publishStatus(statusTopic, "ONLINE", "reconnection", myIp);
                                } else {
                                    publishStatus(statusTopic, "ONLINE", "boot", myIp);
                                }
                            }

                            @Override
                            public void connectionLost(Throwable cause) {
                                Log.e(TAG, "❌ Connexion perdue : " + (cause != null ? cause.getMessage() : "raison inconnue"));
                                isSubscribed = false; // Connexion coupée -> Plus d'abonnement actif

                                // 🐛 CORRECTIF (branche V9_aziz) : automaticReconnect est
                                // désactivé (voir plus haut) — c'est ici qu'on reprend la main
                                // nous-mêmes, IMMÉDIATEMENT à chaque déconnexion (pas seulement
                                // une fois toutes les 3 min via le watchdog externe). isInitializing
                                // est déjà à false à ce stade (la connexion initiale avait réussi,
                                // le thread qui l'a établie est déjà sorti de sa boucle), donc
                                // cet appel démarre bien une nouvelle tentative propre.
                                init(appContext);
                            }

                            @Override
                            public void messageArrived(String topic, MqttMessage message) {
                                try {
                                    if (message == null || message.getPayload() == null) return;
                                    // 🐛 BUG ARABE/ACCENTS : new String(bytes) sans charset utilise
                                    // le charset "par défaut" de la JVM, qui peut varier selon
                                    // l'environnement. On force UTF-8 explicitement (c'est aussi ce
                                    // que mosquitto_pub envoie par défaut), sinon les caractères
                                    // arabes/accentués arrivent corrompus ("???" ou symboles bizarres).
                                    String payload = new String(message.getPayload(), java.nio.charset.StandardCharsets.UTF_8);
                                    if (payload.trim().isEmpty()) return;

                                    MqttMessageListener listener = messageListener;
                                    if (listener != null) {
                                        listener.onMessageReceived(topic, payload);
                                    }
                                } catch (Throwable e) {
                                    Log.e(TAG, "Erreur traitement message : " + e.getMessage());
                                }
                            }

                            @Override
                            public void deliveryComplete(IMqttDeliveryToken token) {}
                        });

                        Log.d(TAG, "Connexion au broker...");
                        client.connect(options);
                        return;
                    } catch (Throwable e) {
                        isSubscribed = false;
                        long backoff = Math.min(RECONNECT_MAX_MS, RECONNECT_BASE_MS * (long) Math.min(8, attempt));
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
        currentInitThread = initThread; // 🐛 voir forceResetIfStuck()
        initThread.setDaemon(true);
        initThread.start();
    }

    /**
     * 🐛 CORRECTIF "coupure internet longue = le service ne revient jamais" (branche V9_aziz) :
     * à appeler périodiquement (le watchdog de MainSystemService le fait déjà toutes les
     * 60s). Si une tentative de (re)connexion est "en cours" depuis plus de
     * STUCK_INIT_TIMEOUT_MS (2 min — largement plus que le temps normal d'un essai +
     * backoff), on considère le thread comme figé : on l'interrompt de force et on
     * débloque isInitializing pour qu'un prochain appel à init() puisse repartir sur
     * un client tout neuf. Sans ça, un seul appel client.connect() bloqué condamne le
     * service à ne plus jamais se reconnecter, même quand internet revient.
     *
     * Ne fait rien si aucune init n'est en cours, ou si elle est en cours depuis peu
     * (fonctionnement normal) — donc sans effet de bord en usage courant.
     */
    public static void forceResetIfStuck() {
        if (!isInitializing) return;
        long elapsed = System.currentTimeMillis() - initStartedAtMs;
        if (elapsed < STUCK_INIT_TIMEOUT_MS) return;

        Log.e(TAG, "🔒 Thread de reconnexion MQTT figé depuis " + (elapsed / 1000) + "s, déblocage forcé.");
        try {
            Thread stuck = currentInitThread;
            if (stuck != null && stuck.isAlive()) {
                stuck.interrupt();
            }
        } catch (Throwable ignored) {}

        synchronized (lock) {
            isInitializing = false;
        }
    }

    /**
     * Tente de récupérer l'IP WAN en arrière-plan toutes les 15 secondes jusqu'au succès.
     */
    public static String getDeviceName(Context context) {
        if (context == null) {
            return Build.MODEL;
        }

        try {
            String deviceName = Settings.Global.getString(
                    context.getContentResolver(),
                    Settings.Global.DEVICE_NAME
            );

            if (TextUtils.isEmpty(deviceName)) {
                deviceName = Settings.Secure.getString(
                        context.getContentResolver(),
                        "bluetooth_name"
                );
            }

            if (TextUtils.isEmpty(deviceName)) {
                deviceName = Build.MODEL;
            }

            return deviceName;

        } catch (Exception e) {
            return Build.MODEL;
        }
    }
    private static void startWanIpFetchLoop() {
        Thread ipThread = new Thread(() -> {
            int attempts = 0;
            while (true) {
                attempts++;
                Log.d(TAG, "🔍 Tentative de récupération de l'IP WAN #" + attempts);
                String ip = getExternalIpAddress();

                if (ip != null && !ip.contains("Offline") && !ip.contains("Indisponible")) {
                    cachedWanIp = ip;
                    Log.i(TAG, "✅ IP WAN récupérée avec succès : " + cachedWanIp);

                    // Une fois l'IP WAN récupérée, on met à jour notre statut MQTT en ligne
                    try {
                        String cleanIp = getLanIp().replace(".", "").replace("Indisponible", "0").trim();
                        publishStatus("maison/boitier/status/" + cleanIp, "ONLINE", "wan_ip_updated", getLanIp());
                    } catch (Throwable ignored) {}

                    break; // Succès : On sort de la boucle définitivement
                }

                // Attente de 15 secondes avant la prochaine tentative (laisse le temps au Wi-Fi de se connecter)
                try {
                    Thread.sleep(15_000L);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    break;
                }
            }
        }, "WanIpFetcher");
        ipThread.setDaemon(true);
        ipThread.start();
    }

    private static void publishStatus(String topic, String status, String eventType, String lanIp) {
        publishExecutor.execute(() -> {
            try {
                MqttClient localClient;
                synchronized (lock) {
                    localClient = client;
                }
                if (localClient != null && localClient.isConnected()) {
                    String payload = "{"
                            + "\"status\":\"" + status + "\","
                            + "\"event\":\"" + eventType + "\","
                            + "\"device_name\":\"" + cachedDeviceName + "\","
                            + "\"ip_wan\":\"" + (cachedWanIp.isEmpty() ? "En attente..." : cachedWanIp) + "\","
                            + "\"ip_lan\":\"" + lanIp + "\","
                            + "\"mac\":\"" + cachedMac + "\","
                            + "\"datetime\":\"" + getCurrentDatetime() + "\""
                            + "}";
                    MqttMessage msg = new MqttMessage(payload.getBytes(java.nio.charset.StandardCharsets.UTF_8));
                    msg.setQos(1);
                    msg.setRetained(true);
                    localClient.publish(topic, msg);
                }
            } catch (Throwable t) {
                Log.e(TAG, "Erreur publication statut : " + t.getMessage());
            }
        });
    }

    private static void subscribeToTopics(String myIp, String myMac) {
        try {
            if (client != null && client.isConnected()) {
                List<String> topics = new ArrayList<>();
                topics.add(TOPIC_ALL);
                if (myIp != null && !myIp.equals("Indisponible")) {
                    topics.add("maison/ip/" + myIp);
                }
                topics.add("maison/mac/" + myMac);
               // client.subscribe(topics.toArray(new String[0]));

                client.subscribe("maison/ip/" + myIp);
                isSubscribed = true; // ⚡ Abonnement réussi et actif !
                subscribedIp = myIp; // 🐛 mémorise l'IP réellement souscrite (voir champ ci-dessus)
                Log.i(TAG, "✍️ Abonnement aux topics d'écoute réussi.");
            }
        } catch (MqttException e) {
            isSubscribed = false;
            Log.e(TAG, "Erreur abonnements : " + e.getMessage());
        }
    }

    /**
     * 🐛 CORRECTIF changement d'IP en cours de route (branche V9_aziz) : à appeler
     * périodiquement (le heartbeat de MainSystemService le fait déjà toutes les 60s)
     * avec l'IP LAN actuelle. Si elle diffère de celle souscrite au démarrage, on
     * désabonne l'ancien topic "maison/ip/<ancienne_ip>" et on s'abonne au nouveau —
     * sans attendre une reconnexion complète du client (qui ne se produit pas
     * forcément si le socket TCP reste ouvert malgré le changement d'IP locale).
     */
    public static void refreshSubscriptionIfIpChanged(String currentIp) {
        if (currentIp == null || currentIp.isEmpty() || currentIp.equals("Indisponible")) return;
        if (currentIp.equals(subscribedIp)) return;

        try {
            MqttClient localClient;
            synchronized (lock) {
                localClient = client;
            }
            if (localClient == null || !localClient.isConnected()) return; // sera repris au prochain connectComplete()

            String previousIp = subscribedIp;
            if (previousIp != null && !previousIp.isEmpty()) {
                try { localClient.unsubscribe("maison/ip/" + previousIp); } catch (Throwable ignored) {}
            }
            localClient.subscribe("maison/ip/" + currentIp);
            subscribedIp = currentIp;
            Log.i(TAG, "🔁 IP LAN changée (" + previousIp + " → " + currentIp + "), resouscription MQTT réussie.");
        } catch (Throwable t) {
            Log.e(TAG, "Erreur resouscription après changement d'IP : " + t.getMessage());
        }
    }

    public static void publish(final String topic, final String payload) {
        if (topic == null || topic.isEmpty() || payload == null) return;
        publishExecutor.execute(() -> {
            try {
                MqttClient localClient;
                synchronized (lock) {
                    localClient = client;
                }
                if (localClient == null || !localClient.isConnected()) return;
                MqttMessage msg = new MqttMessage(payload.getBytes(java.nio.charset.StandardCharsets.UTF_8));
                msg.setQos(1);
                localClient.publish(topic, msg);
            } catch (Throwable t) {
                Log.e(TAG, "Erreur publish : " + t.getMessage());
            }
        });
    }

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
            }
        } catch (MqttException e) {
            Log.e(TAG, "Erreur vidage topic : " + e.getMessage());
        }
    }

    // --- IDENTIFICATION MATÉRIELLE ---

    public static String getRobustMacAddress(Context context) {
        String id = getPropMac();
        if (isValid(id)) return id;
        id = getJavaMac();
        if (isValid(id)) return id;
        id = getFileMac();
        if (isValid(id)) return id;
        if (context != null) {
            id = Settings.Secure.getString(context.getContentResolver(), Settings.Secure.ANDROID_ID);
            if (id != null) return "AID-" + id.toUpperCase();
        }
        return "N/A";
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

    private static String getSerialNumberFromSystem() {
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

    public static String getExternalIpAddress() {
        String[] apis = {
                "https://api.ipify.org",
                "https://ifconfig.me/ip",
                "https://icanhazip.com"
        };

        for (String apiUrl : apis) {
            HttpURLConnection urlConnection = null;
            try {
                URL url = new URL(apiUrl);
                urlConnection = (HttpURLConnection) url.openConnection();
                urlConnection.setConnectTimeout(6000);
                urlConnection.setReadTimeout(6000);
                urlConnection.setRequestProperty("User-Agent", "Mozilla/5.0 (Windows NT 10.0; Win64; x64)");

                int responseCode = urlConnection.getResponseCode();
                if (responseCode == HttpURLConnection.HTTP_OK) {
                    BufferedReader reader = new BufferedReader(new InputStreamReader(urlConnection.getInputStream()));
                    String ip = reader.readLine();
                    reader.close();
                    if (ip != null && !ip.trim().isEmpty()) {
                        return ip.trim();
                    }
                }
            } catch (Exception e) {
                Log.w(TAG, "⚠️ API " + apiUrl + " en échec, tentative sur la suivante...");
            } finally {
                if (urlConnection != null) {
                    urlConnection.disconnect();
                }
            }
        }
        return "Indisponible (Offline)";
    }
}