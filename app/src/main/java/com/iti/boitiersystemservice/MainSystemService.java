package com.iti.boitiersystemservice;

import android.accessibilityservice.AccessibilityService;
import android.app.Notification;
import android.app.NotificationChannel;
import android.app.NotificationManager;
import android.content.Context;
import android.content.Intent;
import android.content.pm.ServiceInfo;
import android.os.Build;
import android.os.Handler;
import android.os.HandlerThread;
import android.os.Looper;
import android.os.PowerManager;
import android.util.Log;
import android.view.accessibility.AccessibilityEvent;
import android.view.accessibility.AccessibilityNodeInfo;

import androidx.core.app.NotificationCompat;

import com.iti.boitiersystemservice.utils.MqttManager;

import org.json.JSONObject;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.net.InetAddress;
import java.net.NetworkInterface;
import java.text.SimpleDateFormat;
import java.util.Collections;
import java.util.Date;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

public class MainSystemService extends AccessibilityService {
    private static final String TAG = "BOITIER_SERVICE";
    private static final String GENERAL_TOPIC = "maison/android/actions";
    private static final String CHANNEL_ID = "BoitierServiceChannel";
    private static final int NOTIFICATION_ID = 999;

    private static final String HEARTBEAT_TOPIC_TEMPLATE = "maison/heartbeat/%s";
    private static final long WAKELOCK_TIMEOUT_MS = 8L * 60L * 60L * 1000L;
    private static final long ACCESSIBILITY_THROTTLE_MS = 1000L;

    private PowerManager.WakeLock wakeLock;
    private final SimpleDateFormat sdf = new SimpleDateFormat("yyyy-MM-dd HH:mm:ss", Locale.getDefault());
    private final String TARGET_MAC = "D9:F5:1D:A1:C6:93";

    // ⚡ CACHES EN MÉMOIRE POUR ÉVITER DÉFINITIVEMENT TOUT ANR
    private volatile String cachedMac = "N/A";
    private volatile String cachedLanIp = "Indisponible";

    private ScheduledExecutorService heartbeatScheduler;
    private HandlerThread accessibilityThread;
    private Handler accessibilityHandler;
    private long lastAccessibilityScanMs = 0L;

    private int mqttDisconnectedCycles = 0;
    private static final int MQTT_WATCHDOG_THRESHOLD = 3;

    /**
     * Pool borné pour les tâches courtes (PID, shell, init MQTT) au lieu de
     * créer un new Thread() à chaque fois.
     *
     * Pourquoi : chaque new Thread() alloue 256 KB-1 MB de stack + structures
     * kernel. Sur une TV TCL avec 1.5 GB de RAM, lancer 50 threads en 5 min
     * (cas du watchdog en boucle au boot) = 50-100 MB de RAM consommés rien
     * que pour ça. Avec un pool borné à 3 threads, on plafonne ~3 MB max.
     */
    private final java.util.concurrent.ExecutorService taskExecutor =
            new java.util.concurrent.ThreadPoolExecutor(
                    1,                                     // core threads
                    3,                                     // max threads
                    60L, TimeUnit.SECONDS,                 // keep-alive
                    new java.util.concurrent.LinkedBlockingQueue<>(20),  // queue bornée
                    r -> {
                        Thread t = new Thread(r, "BoitierTaskExec");
                        t.setDaemon(true);
                        t.setPriority(Thread.NORM_PRIORITY - 1);
                        return t;
                    },
                    new java.util.concurrent.ThreadPoolExecutor.DiscardOldestPolicy()
            );

    private void startServiceInForeground() {
        try {
            if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.O) {
                NotificationChannel serviceChannel = new NotificationChannel(
                        CHANNEL_ID,
                        "Boitier Service Channel",
                        NotificationManager.IMPORTANCE_LOW
                );
                NotificationManager manager = getSystemService(NotificationManager.class);
                if (manager != null) {
                    manager.createNotificationChannel(serviceChannel);
                }
            }

            Notification notification = new NotificationCompat.Builder(this, CHANNEL_ID)
                    .setContentTitle("Boitier System")
                    .setContentText("Liaison MQTT active")
                    .setSmallIcon(android.R.drawable.ic_dialog_info)
                    .setPriority(NotificationCompat.PRIORITY_LOW)
                    .setOngoing(true)
                    .build();

            if (Build.VERSION.SDK_INT >= 34) {
                try {
                    startForeground(NOTIFICATION_ID, notification,
                            ServiceInfo.FOREGROUND_SERVICE_TYPE_SPECIAL_USE);
                } catch (Throwable t) {
                    startForeground(NOTIFICATION_ID, notification);
                }
            } else {
                startForeground(NOTIFICATION_ID, notification);
            }
        } catch (Throwable e) {
            Log.e(TAG, "Erreur startForeground : " + e.getMessage());
        }
    }

    @Override
    protected void onServiceConnected() {
        super.onServiceConnected();
        Log.e(TAG, "🚀 SERVICE CONNECTÉ (INITIALISATIONS AVEC TRIPLE SÉCURITÉ ANR)");

        installGlobalCrashHandler();
        startServiceInForeground();

        // Bloquer la mise en veille de la TV
        try {
            PowerManager pm = (PowerManager) getSystemService(Context.POWER_SERVICE);
            if (pm != null) {
                wakeLock = pm.newWakeLock(PowerManager.PARTIAL_WAKE_LOCK, "Boitier::WakelockTag");
                wakeLock.setReferenceCounted(false);
                wakeLock.acquire(WAKELOCK_TIMEOUT_MS);
            }
        } catch (Throwable t) {
            Log.e(TAG, "WakeLock KO : " + t.getMessage());
        }

        // Thread dédié pour l'accessibilité
        try {
            accessibilityThread = new HandlerThread("BoitierAccessibilityWorker");
            accessibilityThread.start();
            accessibilityHandler = new Handler(accessibilityThread.getLooper());
        } catch (Throwable t) {
            Log.e(TAG, "Worker accessibilité KO : " + t.getMessage());
        }

        // ⚡ INITS EN ARRIÈRE-PLAN (Aucun blocage de l'UI Thread)
        new Thread(() -> {
            try {
                // 1. Récupération et mise en cache de la MAC locale
                cachedMac = getLanMacFromSystemProperties();
                Log.i(TAG, "⚡ Adresse MAC stockée : " + cachedMac);

                // 2. Récupération et mise en cache de l'IP LAN locale
                cachedLanIp = getLanIp();
                Log.i(TAG, "⚡ Adresse IP LAN stockée : " + cachedLanIp);

                // 3. Initialisation MQTT (Déclenche en parallèle la boucle asynchrone pour l'IP WAN)
                MqttManager.init(getApplicationContext());
                MqttManager.setListener((topic, message) ->
                        new Handler(Looper.getMainLooper()).post(() -> traiterCommandeMqtt(message, topic)));

                // 4. Premier envoi de statut
                sendMqttStatus("Démarrage", "Service actif", TARGET_MAC, GENERAL_TOPIC);
            } catch (Throwable t) {
                Log.e(TAG, "Init background échouée : " + t.getMessage());
            }
        }, "BoitierInitThread").start();

        startHeartbeatChain();
    }

    private void installGlobalCrashHandler() {
        try {
            final Thread.UncaughtExceptionHandler previous = Thread.getDefaultUncaughtExceptionHandler();
            Thread.setDefaultUncaughtExceptionHandler((t, e) -> {
                Log.e(TAG, "💥 Crash sur le thread '" + t.getName() + "' : " + e.getMessage(), e);
                if (previous != null) {
                    previous.uncaughtException(t, e);
                }
            });
        } catch (Throwable ignored) {}
    }

    private void startHeartbeatChain() {
        if (heartbeatScheduler == null || heartbeatScheduler.isShutdown()) {
            heartbeatScheduler = Executors.newSingleThreadScheduledExecutor(r -> {
                Thread t = new Thread(r, "BoitierHeartbeat");
                t.setDaemon(true);
                return t;
            });

            heartbeatScheduler.scheduleAtFixedRate(() -> {
                try {
                    checkMqttWatchdog();
                    sendHeartbeat();
                    refreshWakelock();
                } catch (Throwable t) {
                    Log.e(TAG, "Heartbeat error : " + t.getMessage());
                }
            }, 5, 60, TimeUnit.SECONDS);
        }
    }

    private void refreshWakelock() {
        try {
            if (wakeLock != null) {
                if (wakeLock.isHeld()) wakeLock.release();
                wakeLock.acquire(WAKELOCK_TIMEOUT_MS);
            }
        } catch (Throwable ignored) {}
    }

    private void checkMqttWatchdog() {
        try {
            if (MqttManager.isConnected()) {
                mqttDisconnectedCycles = 0;
                return;
            }

            mqttDisconnectedCycles++;
            Log.w(TAG, "⚠️ MQTT hors ligne (cycle " + mqttDisconnectedCycles + "/" + MQTT_WATCHDOG_THRESHOLD + ")");

            // ⚠️ INTERDIT ICI :
            //   - Toast.makeText.show() depuis un service en arrière-plan.
            //     Sur Android 12+ et Android TV TCL, ça lève BadTokenException
            //     ou sature la queue WindowManagerService → ANR garanti après
            //     quelques cycles (60s/cycle). Le feedback visuel doit passer
            //     par MQTT (le serveur voit `broker_connected:false` dans le
            //     prochain heartbeat) ou par une Notification (cf. doc Android).
            //   - new Handler(Looper.getMainLooper()).post(...) avec un travail
            //     non trivial : on ralentit le main thread alors qu'on n'en a
            //     pas besoin (le watchdog tourne déjà hors UI thread).

            if (mqttDisconnectedCycles >= MQTT_WATCHDOG_THRESHOLD) {
                Log.e(TAG, "🔁 Watchdog : Redémarrage du MqttManager...");
                mqttDisconnectedCycles = 0;
                taskExecutor.execute(() -> {
                    try {
                        MqttManager.init(getApplicationContext());
                        MqttManager.setListener((topic, message) ->
                                new Handler(Looper.getMainLooper()).post(() -> traiterCommandeMqtt(message, topic)));
                    } catch (Throwable t) {
                        Log.e(TAG, "Erreur Watchdog Init : " + t.getMessage());
                    }
                });
            }
        } catch (Throwable t) {
            Log.e(TAG, "checkMqttWatchdog error : " + t.getMessage());
        }
    }
    private int consecutiveFailures = 0; // Compteur de sécurité
    private void sendHeartbeat() {
        try {
            // Mise à jour rapide de l'IP LAN au cas où elle aurait changé
            String currentLanIp = getLanIp();
            if (currentLanIp == null || currentLanIp.equals("Indisponible") || currentLanIp.isEmpty()) {
                return;
            }
            cachedLanIp = currentLanIp; // Rafraîchissement du cache en arrière-plan (sans risque d'ANR)

            String topic = String.format(HEARTBEAT_TOPIC_TEMPLATE, cachedLanIp);

            // ⚡ RÉCUPÉRATION SÉPARÉE DES DEUX ÉTATS MQTT
            boolean isConnectedToBroker = MqttManager.isConnected();
            boolean isSubscribedToTopics = MqttManager.isSubscribed();
            if (isConnectedToBroker && !isSubscribedToTopics) {
                Log.e(TAG, "❌ [Watchdog] Connexion active mais Subscriber KO détecté lors du publish ! Relance immédiate...");
                consecutiveFailures++;
                Log.w(TAG, "⚠️ Détection de subscriber KO (Échec consécutif: " + consecutiveFailures + "/3)");

                // ⚡ On attend d'avoir 3 échecs consécutifs (soit 3 minutes) avant de déclarer le subscriber mort.
                // Cela laisse le temps à TOD de finir de charger sa vidéo sans que ton service ne sature la TV en se reconnectant.
                if (consecutiveFailures >= 5) {
                    Log.e(TAG, "❌ Subscriber KO confirmé après 3 minutes. Relance du MQTT...");
                    consecutiveFailures = 0;
                    MqttManager.init(this); // Relance unique
                }
                // On force le redémarrage complet du Broker et du Topic
               // MqttManager.init(this);

                // On arrête l'exécution de cette méthode.
                // Le processus d'initialisation en arrière-plan va recréer le client et renvoyer un statut ONLINE tout neuf.
                return;
            }
            JSONObject payload = new JSONObject();
            payload.put("status", "ONLINE");
            payload.put("broker_connected", isConnectedToBroker);  // ⚡ État physique (true/false)
            payload.put("subscribed", isSubscribedToTopics);        // ⚡ État de l'écoute des commandes (true/false)
            payload.put("mac_lan", cachedMac);
            payload.put("ip_lan", cachedLanIp);
            payload.put("device_name", MqttManager.getdevicename());
            payload.put("ip_wan", MqttManager.getCachedWanIp());    // ⚡ Lecture du cache partagé
            payload.put("datetime", sdf.format(new Date()));

            MqttManager.publish(topic, payload.toString());
        } catch (Exception e) {
            Log.e(TAG, "Échec envoi Heartbeat : " + e.getMessage());
        }
    }

    private void traiterCommandeMqtt(String commande, String topic) {
        if (commande == null) return;
        try {
            commande = commande.trim();
            if (commande.isEmpty()) return;

            Log.d(TAG, "Ordre reçu : " + commande);
            String cmdUpper = commande.toUpperCase();

            if (cmdUpper.startsWith("PID:")) {
                String pkg = commande.substring(4).trim();
                taskExecutor.execute(() -> {
                    String pid = getPidOf(pkg);
                    sendMqttStatus("PID_INFO", "PID de " + pkg + " : " + pid, TARGET_MAC, topic);
                });
                return;
            }

            if (cmdUpper.startsWith("OPEN:")) {
                ouvrirApplication(commande.substring(5).trim(), topic);
                return;
            }

            if (cmdUpper.startsWith("PID_")) {
                String pidCommand = commande.substring(4).trim();
                taskExecutor.execute(() -> {
                    String result = get_pid(pidCommand);
                    sendMqttStatus("PID_RAW", "Commande " + pidCommand + " => " + result, TARGET_MAC, topic);
                });
                return;
            }

            if (cmdUpper.startsWith("NAME:")) {
                ouvrirApplication(commande.substring(5).trim(), topic);
                return;
            }

            if (cmdUpper.startsWith("K:")) {
                try {
                    int keyCode = Integer.parseInt(commande.substring(2).trim());
                    executerShell("input keyevent " + keyCode);
                } catch (Exception e) {
                    Log.e(TAG, "Format touche KO");
                }
                return;
            }

            switch (cmdUpper) {
                case "ARRET":
                    sendMqttStatus("Arrêt", "Fermeture demandée", TARGET_MAC, topic);
                    new Handler(Looper.getMainLooper()).postDelayed(this::stopServiceProprement, 1000);
                    break;
                case "ADB":
                    // ⚡ Déportation de la séquence de navigation sur le thread secondaire
                    if (accessibilityHandler != null) {
                        accessibilityHandler.post(this::executerSequenceNavigation);
                    }
                    break;
                case "NETFLIX":
                    ouvrirApplication("com.netfix.ninja", topic);
                    break;
                case "VPN":
                    ouvrirApplication("com.eisvpn.client", topic);
                    break;
                case "MEDICAL":
                    ouvrirApplication("com.kl.visionsdkdemo", topic);
                    break;
                case "CLOSE_YOUTUBE":
                    executerShell("am force-stop com.google.android.youtube.tv");
                    sendMqttStatus("SYSTEM", "YouTube a été arrêté", TARGET_MAC, topic);
                    break;
                case "IPTV":
                    ouvrirApplication("com.mvas.stb.emu.pro", topic);
                    break;
                case "FSTB":
                    // ⚡ Déportation de la fermeture d'application lourde sur le thread secondaire
                    if (accessibilityHandler != null) {
                        accessibilityHandler.post(() -> fermerApplication("com.mvas.stb.emu.pro"));
                    }
                    break;
                case "STB":
                    executerShell("am start -n com.mvas.stb.emu.pro/com.mvas.stbemu.activities.MainActivity");
                    break;
                case "PIDOF":
                    taskExecutor.execute(() -> {
                        String pid = getPidOf("com.mvas.stb.emu.pro");
                        sendMqttStatus("PID_INFO", "PID de STBEMU : " + pid, TARGET_MAC, topic);
                    });
                    break;
                case "YOUTUBE":
                    ouvrirApplication("com.google.android.youtube.tv", topic);
                    break;
                case "TOD":
                    ouvrirApplication("com.todtv.tod", topic);
                    break;
                case "ITI":
                    ouvrirApplication("com.mvas.stb.emu.pro", topic);
                    break;
                case "STATUS":
                    sendMqttStatus("Update", "Refresh manuel", TARGET_MAC, topic);
                    break;
            }
        } catch (Throwable t) {
            Log.e(TAG, "Erreur traitement commande", t);
        }
    }

    private void stopServiceProprement() {
        try {
            if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.N) {
                stopForeground(STOP_FOREGROUND_REMOVE);
            } else {
                stopForeground(true);
            }
        } catch (Throwable ignored) {}
    }

    /** Timeout max d'une commande shell avant qu'on la kill (anti-fuite FD/mémoire). */
    private static final long SHELL_HARD_TIMEOUT_MS = 5_000L;

    private void executerShell(final String cmd) {
        if (cmd == null || cmd.isEmpty()) return;
        Thread t = new Thread(() -> {
            Process process = null;
            try {
                process = Runtime.getRuntime().exec(cmd);
                drainSilently(process.getInputStream());
                drainSilently(process.getErrorStream());

                // ⚡ waitFor BORNÉ : si la commande ne finit pas en 5 s, on la
                // tue de force pour libérer le FD et la RAM associée. Sans ça,
                // des commandes bloquantes (logcat, top -d, etc.) gardent un
                // file descriptor + le buffer stdout en mémoire indéfiniment.
                boolean finished;
                if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.O) {
                    finished = process.waitFor(SHELL_HARD_TIMEOUT_MS, TimeUnit.MILLISECONDS);
                } else {
                    // Pas de waitFor avec timeout avant API 26 → on simule en polling.
                    long deadline = System.currentTimeMillis() + SHELL_HARD_TIMEOUT_MS;
                    finished = false;
                    while (System.currentTimeMillis() < deadline) {
                        try {
                            process.exitValue();
                            finished = true;
                            break;
                        } catch (IllegalThreadStateException its) {
                            try { Thread.sleep(100); } catch (InterruptedException ignored) {}
                        }
                    }
                }
                if (!finished) {
                    Log.w(TAG, "Shell TIMEOUT (>" + SHELL_HARD_TIMEOUT_MS + "ms) : " + cmd);
                }
            } catch (Throwable e) {
                Log.e(TAG, "Erreur Shell : " + e.getMessage());
            } finally {
                if (process != null) {
                    try { process.destroy(); } catch (Throwable ignored) {}
                }
            }
        }, "BoitierShell");
        t.setDaemon(true);
        t.start();
    }

    private static void drainSilently(final java.io.InputStream is) {
        if (is == null) return;
        Thread d = new Thread(() -> {
            byte[] buf = new byte[1024];
            try {
                while (is.read(buf) >= 0) {}
            } catch (Throwable ignored) {
            } finally {
                try { is.close(); } catch (Throwable ignored) {}
            }
        }, "BoitierShell-drain");
        d.setDaemon(true);
        d.start();
    }

    private String getPidOf(String packageName) {
        Process process = null;
        BufferedReader reader = null;
        try {
            process = Runtime.getRuntime().exec("pidof " + packageName);
            reader = new BufferedReader(new InputStreamReader(process.getInputStream()));
            String line = reader.readLine();
            drainSilently(process.getErrorStream());
            if (line != null && !line.trim().isEmpty()) {
                return line.trim();
            }
        } catch (Exception e) {
            Log.e(TAG, "Erreur pidof : " + e.getMessage());
        } finally {
            if (reader != null) try { reader.close(); } catch (Throwable ignored) {}
            if (process != null) try { process.destroy(); } catch (Throwable ignored) {}
        }
        return "Non lancé";
    }

    private void ouvrirApplication(final String packageName, final String TOPIC) {
        if (packageName == null || packageName.trim().isEmpty()) {
            return;
        }
        final String pkg = packageName.trim();

        boolean intentLaunched = false;
        try {
            Intent intent = getPackageManager().getLaunchIntentForPackage(pkg);
            if (intent != null) {
                intent.addFlags(Intent.FLAG_ACTIVITY_NEW_TASK);
                intent.addFlags(Intent.FLAG_ACTIVITY_REORDER_TO_FRONT);
                intent.addFlags(Intent.FLAG_ACTIVITY_SINGLE_TOP);
                startActivity(intent);
                intentLaunched = true;
            }
        } catch (Throwable e) {
            Log.w(TAG, "Stratégie 1 KO");
        }

        // ⚡ Exécution via le pool borné : on n'allouera jamais > 3 threads simultanés
        taskExecutor.execute(() -> {
            try { Thread.sleep(800); } catch (InterruptedException ignored) {}
            executerShell("monkey -p " + pkg + " -c android.intent.category.LAUNCHER 1");

            try { Thread.sleep(1000); } catch (InterruptedException ignored) {}
            executerShell("am start --user 0 -a android.intent.action.MAIN -c android.intent.category.LAUNCHER " + pkg);
        });

        sendMqttStatus("MESSAGE_RECU", "APP_LAUNCH_" + (intentLaunched ? "SUCCESS" : "FALLBACK") + "__" + pkg, TARGET_MAC, TOPIC);
    }

    private String getLanMacFromSystemProperties() {
        Process process = null;
        BufferedReader reader = null;
        try {
            process = Runtime.getRuntime().exec("getprop ro.boot.mac");
            reader = new BufferedReader(new InputStreamReader(process.getInputStream()));
            String line = reader.readLine();
            drainSilently(process.getErrorStream());
            return (line != null && !line.isEmpty()) ? line.trim().toUpperCase() : "N/A";
        } catch (Exception ignored) {
            return "N/A";
        } finally {
            if (reader != null) try { reader.close(); } catch (Throwable ignored) {}
            if (process != null) try { process.destroy(); } catch (Throwable ignored) {}
        }
    }

    private String getLanIp() {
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

    private String get_pid(String commande) {
        Process process = null;
        BufferedReader reader = null;
        try {
            process = Runtime.getRuntime().exec(commande);
            reader = new BufferedReader(new InputStreamReader(process.getInputStream()));
            String line = reader.readLine();
            drainSilently(process.getErrorStream());
            return (line != null && !line.isEmpty()) ? line.trim().toUpperCase() : "N/A";
        } catch (Exception ignored) {
            return "N/A";
        } finally {
            if (reader != null) try { reader.close(); } catch (Throwable ignored) {}
            if (process != null) try { process.destroy(); } catch (Throwable ignored) {}
        }
    }

    private void sendMqttStatus(String action, String detail, String bleTarget, String TOPIC_unique) {
        try {
            JSONObject data = new JSONObject();
            data.put("TYPE", "APP_LAUNCH");
            data.put("Action", action);
            data.put("Detail", detail);
            data.put("device_name", MqttManager.getdevicename());
            data.put("datetime", sdf.format(new Date()));
            data.put("mac_lan", cachedMac); // ⚡ Lecture rapide du cache
            data.put("ip_wan", MqttManager.getCachedWanIp()); // ⚡ Lecture rapide du cache partagé
            data.put("IP_LAN", cachedLanIp); // ⚡ Lecture rapide du cache

            MqttManager.publish(TOPIC_unique, data.toString());
        } catch (Exception e) {
            Log.e(TAG, "Erreur préparation statut MQTT : " + e.getMessage());
        }
    }

    @Override
    public void onAccessibilityEvent(AccessibilityEvent event) {
        if (event == null) return;

        // 1. Filtrage ultra-rapide du type d'événement
        int eventType = event.getEventType();
        if (eventType != AccessibilityEvent.TYPE_WINDOW_STATE_CHANGED &&
                eventType != AccessibilityEvent.TYPE_WINDOWS_CHANGED) {
            return;
        }

        // 2. Récupération du package
        CharSequence pkg = event.getPackageName();
        if (pkg == null) return;
        String p = pkg.toString();

        // 3. Filtrage par package : on ignore TOUT le reste pour libérer le processeur
        if (!p.equals("com.android.systemui") && !p.equals("android") && !p.contains("settings")) {
            return;
        }

        // 4. Limite de fréquence (Throttling)
        long now = System.currentTimeMillis();
        if (now - lastAccessibilityScanMs < ACCESSIBILITY_THROTTLE_MS) return;
        lastAccessibilityScanMs = now;

        // 5. Envoi du scan sur le thread secondaire
        if (accessibilityHandler != null) {
            accessibilityHandler.post(this::scanForAdbPopup);
        }
    }

    /**
     * Recycle TOUS les nodes d'une liste (sans relever d'exception).
     *
     * ⚠️ CRITIQUE pour la RAM : findAccessibilityNodeInfosByText() retourne des
     * AccessibilityNodeInfo qui DOIVENT être recyclés (recycle()) sinon ils
     * s'accumulent dans le pool mémoire de l'AccessibilityService.
     *
     * Sur Android API < 33, chaque node = 4-12 KB de heap. À 50 nodes par scan
     * et 1 scan/seconde, ça fuit 200-600 KB/sec → 1-3 GB après 1 heure sur une
     * TV qui n'a que 1.5 GB de RAM. C'est la PRINCIPALE cause d'ANR sur TCL.
     *
     * Note : sur API 33+ recycle() est marqué deprecated et ne fait plus rien
     * (le système gère). On l'appelle quand même pour la compatibilité < 33.
     */
    private static void recycleAll(List<AccessibilityNodeInfo> nodes) {
        if (nodes == null) return;
        for (AccessibilityNodeInfo n : nodes) {
            if (n == null) continue;
            try { n.recycle(); } catch (Throwable ignored) {}
        }
    }

    private void scanForAdbPopup() {
        AccessibilityNodeInfo rootNode = null;
        List<AccessibilityNodeInfo> nodes = null;
        try {
            rootNode = getRootInActiveWindow();
            if (rootNode == null) return;
            nodes = rootNode.findAccessibilityNodeInfosByText("débogage USB");
            if (nodes == null || nodes.isEmpty()) {
                recycleAll(nodes);
                nodes = rootNode.findAccessibilityNodeInfosByText("USB debugging");
            }
            if (nodes != null && !nodes.isEmpty()) {
                gererPopupAdb(rootNode);
            }
        } catch (Throwable t) {
            Log.e(TAG, "scanForAdbPopup : " + t.getMessage());
        } finally {
            // Recyclage AVANT le rootNode (pour que les enfants soient libérés en premier).
            recycleAll(nodes);
            if (rootNode != null) {
                try { rootNode.recycle(); } catch (Throwable ignored) {}
            }
        }
    }

    private void gererPopupAdb(AccessibilityNodeInfo node) {
        List<AccessibilityNodeInfo> checkBoxes = null;
        List<AccessibilityNodeInfo> buttons = null;
        try {
            // --- Checkbox "Toujours autoriser" ---
            checkBoxes = node.findAccessibilityNodeInfosByText("Toujours autoriser");
            if (checkBoxes == null || checkBoxes.isEmpty()) {
                recycleAll(checkBoxes);
                checkBoxes = node.findAccessibilityNodeInfosByText("Always allow");
            }
            if (checkBoxes != null) {
                for (AccessibilityNodeInfo cb : checkBoxes) {
                    if (cb == null) continue;
                    try {
                        if (!cb.isChecked()) {
                            cb.performAction(AccessibilityNodeInfo.ACTION_CLICK);
                        }
                    } catch (Throwable ignored) {}
                }
            }

            // --- Bouton de validation ---
            String[] boutonsCibles = {"Autoriser", "Allow", "OK", "Accepter"};
            for (String texte : boutonsCibles) {
                // Recyclage de la liste précédente avant la suivante
                recycleAll(buttons);
                buttons = node.findAccessibilityNodeInfosByText(texte);
                if (buttons == null) continue;
                for (AccessibilityNodeInfo btn : buttons) {
                    if (btn == null) continue;
                    if (btn.isClickable() && btn.isEnabled()) {
                        btn.performAction(AccessibilityNodeInfo.ACTION_CLICK);
                        sendMqttStatus("ADB_AUTHORIZED", "Clé RSA acceptée", TARGET_MAC, GENERAL_TOPIC);
                        return; // le finally recyclera quand même
                    }
                }
            }
        } catch (Throwable t) {
            Log.e(TAG, "gererPopupAdb : " + t.getMessage());
        } finally {
            recycleAll(checkBoxes);
            recycleAll(buttons);
        }
    }

    private void fermerApplication(String packageName) {
        try {
            Intent intent = new Intent(android.provider.Settings.ACTION_APPLICATION_DETAILS_SETTINGS);
            intent.setData(android.net.Uri.parse("package:" + packageName));
            intent.addFlags(Intent.FLAG_ACTIVITY_NEW_TASK);
            startActivity(intent);

            // ⚡ Délais sur le thread secondaire (PAS le main thread)
            if (accessibilityHandler != null) {
                accessibilityHandler.postDelayed(() -> {
                    AccessibilityNodeInfo rootNode = null;
                    List<AccessibilityNodeInfo> stopNodes = null;
                    try {
                        rootNode = getRootInActiveWindow();
                        if (rootNode == null) return;

                        stopNodes = rootNode.findAccessibilityNodeInfosByText("Forcer l'arrêt");
                        if (stopNodes == null || stopNodes.isEmpty()) {
                            recycleAll(stopNodes);
                            stopNodes = rootNode.findAccessibilityNodeInfosByText("Force stop");
                        }
                        if (stopNodes == null) return;

                        for (AccessibilityNodeInfo node : stopNodes) {
                            if (node == null) continue;
                            if (node.isClickable() && node.isEnabled()) {
                                node.performAction(AccessibilityNodeInfo.ACTION_CLICK);

                                accessibilityHandler.postDelayed(() -> {
                                    AccessibilityNodeInfo confirmNode = null;
                                    List<AccessibilityNodeInfo> okNodes = null;
                                    try {
                                        confirmNode = getRootInActiveWindow();
                                        if (confirmNode == null) return;
                                        okNodes = confirmNode.findAccessibilityNodeInfosByText("OK");
                                        if (okNodes == null) return;
                                        for (AccessibilityNodeInfo ok : okNodes) {
                                            if (ok == null) continue;
                                            ok.performAction(AccessibilityNodeInfo.ACTION_CLICK);
                                            performGlobalAction(GLOBAL_ACTION_BACK);
                                        }
                                    } catch (Throwable t) {
                                        Log.e(TAG, "Confirm fermeture : " + t.getMessage());
                                    } finally {
                                        recycleAll(okNodes);
                                        if (confirmNode != null) {
                                            try { confirmNode.recycle(); } catch (Throwable ignored) {}
                                        }
                                    }
                                }, 500);
                            }
                        }
                    } catch (Throwable t) {
                        Log.e(TAG, "Fermeture appli : " + t.getMessage());
                    } finally {
                        recycleAll(stopNodes);
                        if (rootNode != null) {
                            try { rootNode.recycle(); } catch (Throwable ignored) {}
                        }
                    }
                }, 1200);
            }
        } catch (Exception e) {
            Log.e(TAG, "Erreur fermeture sans root : " + e.getMessage());
        }
    }

    private void executerSequenceNavigation() {
        executerShell("input keyevent 23");

        // ⚡ Plus de Handler sur le MainThread. On gère l'attente directement en séquentiel sur l'Accessibility Thread.
        try {
            Thread.sleep(500);
            executerShell("input keyevent 20");
            Thread.sleep(500);
            executerShell("input keyevent 21");
            Thread.sleep(500);
            executerShell("input keyevent 23");

            // Le clic final doit être lancé sur l'UI Thread
            new Handler(Looper.getMainLooper()).post(this::cliquerSurElementFocus);

            sendMqttStatus("NAV_SUCCESS", "OK-BAS-GAUCHE-OK effectué", TARGET_MAC, GENERAL_TOPIC);
        } catch (InterruptedException e) {
            Log.e(TAG, "Navigation interrompue : " + e.getMessage());
        }
    }

    private void cliquerSurElementFocus() {
        AccessibilityNodeInfo rootNode = null;
        AccessibilityNodeInfo focusedNode = null;
        try {
            rootNode = getRootInActiveWindow();
            if (rootNode != null) {
                focusedNode = rootNode.findFocus(AccessibilityNodeInfo.FOCUS_INPUT);
                if (focusedNode == null) {
                    focusedNode = rootNode.findFocus(AccessibilityNodeInfo.FOCUS_ACCESSIBILITY);
                }
                if (focusedNode != null) {
                    focusedNode.performAction(AccessibilityNodeInfo.ACTION_CLICK);
                }
            }
        } catch (Throwable t) {
            Log.e(TAG, "cliquerSurElementFocus : " + t.getMessage());
        } finally {
            if (focusedNode != null) {
                try { focusedNode.recycle(); } catch (Throwable ignored) {}
            }
            if (rootNode != null) {
                try { rootNode.recycle(); } catch (Throwable ignored) {}
            }
        }
    }

    @Override
    public void onInterrupt() {
        Log.w(TAG, "⚠️ Service d'accessibilité interrompu");
    }

    /**
     * Appelé par le système quand la RAM globale de la TV est faible.
     *
     * Sur TCL TV avec 1-1.5 GB de RAM, c'est CRITIQUE : si on ne libère rien
     * ici, le LowMemoryKiller (lmkd) va tuer notre process en priorité
     * (foreground service ou non, à un certain niveau il tue tout).
     */
    @Override
    public void onLowMemory() {
        super.onLowMemory();
        Log.w(TAG, "🧠 onLowMemory : TV en pression mémoire critique !");
        libererMemoire(true);
    }

    /**
     * Appelé par le système avec différents niveaux de pression mémoire :
     *   TRIM_MEMORY_RUNNING_MODERATE (5) : pression légère
     *   TRIM_MEMORY_RUNNING_LOW      (10): pression moyenne
     *   TRIM_MEMORY_RUNNING_CRITICAL (15): très bientôt killé si on ne libère rien
     *   TRIM_MEMORY_UI_HIDDEN        (20): UI cachée (pas notre cas, on n'a pas d'UI)
     *   TRIM_MEMORY_BACKGROUND       (40): en background, kill possible
     *   TRIM_MEMORY_MODERATE         (60): en background, kill imminent
     *   TRIM_MEMORY_COMPLETE         (80): kill immédiat si rien n'est libéré
     *
     * À chaque niveau on devient plus agressif sur ce qu'on libère.
     */
    @Override
    public void onTrimMemory(int level) {
        super.onTrimMemory(level);
        Log.i(TAG, "🧠 onTrimMemory level=" + level);
        if (level >= TRIM_MEMORY_RUNNING_CRITICAL) {
            // Niveau critique : on libère tout ce qu'on peut
            libererMemoire(true);
        } else if (level >= TRIM_MEMORY_RUNNING_LOW) {
            // Niveau moyen : on libère juste les caches
            libererMemoire(false);
        }
    }

    /**
     * Libère ce qui est libérable sans casser le fonctionnement du service.
     *
     * @param agressif si true, on suggère aussi un GC explicite (pas garanti
     *                 mais peut aider quand on est à 5 secondes du kill).
     */
    private void libererMemoire(boolean agressif) {
        try {
            // 1. Réinit du compteur watchdog si on était dans un état dégradé
            //    (évite de cumuler des relances MQTT si la pression mémoire
            //    était la VRAIE cause de la déconnexion).
            mqttDisconnectedCycles = 0;

            // 2. On force un scan accessibility nettoyant (anti-fuite, au cas où
            //    des nodes seraient retenus quelque part).
            if (accessibilityHandler != null) {
                accessibilityHandler.removeCallbacksAndMessages(null);
            }

            // 3. GC explicite UNIQUEMENT en mode agressif. C'est une suggestion
            //    à la JVM, pas un ordre — mais sur faible RAM Android 12+ ART
            //    obéit en général.
            if (agressif) {
                System.gc();
            }
        } catch (Throwable t) {
            Log.e(TAG, "libererMemoire : " + t.getMessage());
        }
    }

    @Override
    public void onDestroy() {
        try {
            if (heartbeatScheduler != null && !heartbeatScheduler.isShutdown()) {
                heartbeatScheduler.shutdownNow();
            }
        } catch (Throwable ignored) {}

        try {
            if (accessibilityThread != null) {
                accessibilityThread.quitSafely();
                accessibilityThread = null;
            }
        } catch (Throwable ignored) {}

        try {
            if (wakeLock != null && wakeLock.isHeld()) {
                wakeLock.release();
            }
        } catch (Throwable ignored) {}

        // Arrêt propre du pool de tâches (libère la RAM des threads dormants)
        try {
            taskExecutor.shutdownNow();
        } catch (Throwable ignored) {}

        super.onDestroy();
    }
}