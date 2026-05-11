package com.iti.boitiersystemservice;

import android.accessibilityservice.AccessibilityService;
import android.app.ActivityManager;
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

import com.iti.boitiersystemservice.utils.MqttHelper;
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

    // Template de topic basé sur l'IP LAN au lieu de la MAC pour garantir la fiabilité
    private static final String HEARTBEAT_TOPIC_TEMPLATE = "maison/heartbeat/%s";

    // WakeLock avec timeout de sécurité (8 h). Sera renouvelé périodiquement.
    private static final long WAKELOCK_TIMEOUT_MS = 8L * 60L * 60L * 1000L;
    // Anti-spam pour onAccessibilityEvent : on ne re-scanne pas l'arbre plus
    // d'une fois par seconde, même si on reçoit 10 events rapprochés.
    private static final long ACCESSIBILITY_THROTTLE_MS = 1000L;

    private PowerManager.WakeLock wakeLock;
    private final SimpleDateFormat sdf = new SimpleDateFormat("yyyy-MM-dd HH:mm:ss", Locale.getDefault());
    private final String TARGET_MAC = "D9:F5:1D:A1:C6:93";
    private String cachedWanIp = "Récupération...";

    // Planificateur pour le battement de cœur
    private ScheduledExecutorService heartbeatScheduler;
    // Thread de fond pour TOUT travail d'accessibilité (jamais sur le main thread).
    private HandlerThread accessibilityThread;
    private Handler accessibilityHandler;
    private long lastAccessibilityScanMs = 0L;

    // Watchdog MQTT : on compte combien de cycles consécutifs on observe le client
    // déconnecté. Si Paho n'arrive pas à se reconnecter de lui-même au bout de
    // MQTT_WATCHDOG_THRESHOLD cycles, on fait une réinitialisation complète.
    private int mqttDisconnectedCycles = 0;
    private static final int MQTT_WATCHDOG_THRESHOLD = 3; // ~3 minutes (1 min/cycle)

    // Détection des connexions "half-open" : Paho dit isConnected()=true,
    // les publish partent, mais le subscribe est mort. On considère anormal de
    // ne RIEN recevoir pendant plus de 3 min (sachant qu'on publie un self-ping
    // toutes les 60 s et qu'on est censé le recevoir en écho).
    private static final long INBOUND_SILENCE_MAX_MS = 3L * 60_000L; // 3 minutes
    private int mqttSilentCycles = 0;
    private static final int MQTT_SILENCE_THRESHOLD = 2; // 2 cycles consécutifs silencieux

    /**
     * Méthode de création du Foreground Service pour empêcher la TV TCL de le tuer.
     */
    private void startServiceInForeground() {
        try {
            if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.O) {
                NotificationChannel serviceChannel = new NotificationChannel(
                        CHANNEL_ID,
                        "Boitier System Service Channel",
                        NotificationManager.IMPORTANCE_LOW
                );
                NotificationManager manager = getSystemService(NotificationManager.class);
                if (manager != null) {
                    manager.createNotificationChannel(serviceChannel);
                }
            }

            Notification notification = new NotificationCompat.Builder(this, CHANNEL_ID)
                    .setContentTitle("Boitier System")
                    .setContentText("Le service de communication MQTT est actif.")
                    .setSmallIcon(android.R.drawable.ic_dialog_info)
                    .setPriority(NotificationCompat.PRIORITY_LOW)
                    .setOngoing(true)
                    .build();

            // ⚠️ Sur Android 14+ (API 34) il FAUT préciser un foregroundServiceType,
            // sinon le système lève ForegroundServiceTypeException → crash immédiat
            // ("Application ne fonctionne pas, patientez").
            if (Build.VERSION.SDK_INT >= 34) {
                try {
                    startForeground(NOTIFICATION_ID, notification,
                            ServiceInfo.FOREGROUND_SERVICE_TYPE_SPECIAL_USE);
                } catch (Throwable t) {
                    // Fallback si le constructeur 3-arg n'est pas dispo (devices custom)
                    Log.w(TAG, "startForeground typé indisponible, fallback : " + t.getMessage());
                    startForeground(NOTIFICATION_ID, notification);
                }
            } else {
                startForeground(NOTIFICATION_ID, notification);
            }
            Log.d(TAG, "⭐ Service passé en premier plan (Foreground Service)");
        } catch (Throwable e) {
            // Surtout pas de crash ici sinon l'AccessibilityService tombe.
            Log.e(TAG, "Erreur startForeground : " + e.getMessage());
        }
    }

    /**
     * Cette méthode est appelée AUTOMATIQUEMENT dès que tu actives
     * le service dans Paramètres > Accessibilité.
     */
    @Override
    protected void onServiceConnected() {
        super.onServiceConnected();
        Log.e(TAG, "#######################################");
        Log.e(TAG, "✅ SERVICE SYSTÈME CONNECTÉ VIA ACCESSIBILITÉ");
        Log.e(TAG, "#######################################");

        // 0. Filet de sécurité global : on log toute exception non capturée
        // au lieu de laisser le process mourir silencieusement (= "App ne fonctionne pas").
        installGlobalCrashHandler();

        // 1. Lance le service en premier plan pour empêcher TCL de le tuer de force
        startServiceInForeground();

        // 2. Empêcher la veille (avec timeout de sécurité)
        try {
            PowerManager pm = (PowerManager) getSystemService(Context.POWER_SERVICE);
            if (pm != null) {
                wakeLock = pm.newWakeLock(PowerManager.PARTIAL_WAKE_LOCK, "Boitier::WakelockTag");
                wakeLock.setReferenceCounted(false);
                wakeLock.acquire(WAKELOCK_TIMEOUT_MS);
            }
        } catch (Throwable t) {
            Log.e(TAG, "WakeLock impossible : " + t.getMessage());
        }

        // 3. Thread de fond pour le travail d'accessibilité (scans d'arbre)
        try {
            accessibilityThread = new HandlerThread("BoitierAccessibilityWorker");
            accessibilityThread.start();
            accessibilityHandler = new Handler(accessibilityThread.getLooper());
        } catch (Throwable t) {
            Log.e(TAG, "Création worker accessibilité impossible : " + t.getMessage());
        }

        // 4. Initialisation MQTT
        try {
            MqttManager.init(this);
            MqttManager.setListener((topic, message) ->
                    new Handler(Looper.getMainLooper()).post(() -> traiterCommandeMqtt(message, topic)));
        } catch (Throwable t) {
            Log.e(TAG, "Init MQTT échouée : " + t.getMessage());
        }

        // 5. Démarrage de la boucle de Heartbeat basé sur l'IP LAN (Toutes les 60 secondes)
        startHeartbeatChain();

        // 6. Premier message de test
        sendMqttStatus("Démarrage", "Service actif en mode Accessibilité", TARGET_MAC, GENERAL_TOPIC);

        // ⚠️ Pas de Toast.makeText ici : sur Android TV / Android 12+, afficher un
        // Toast depuis un service en arrière-plan peut lever
        // BadTokenException et crasher le service.
    }

    /**
     * Capture toute exception non gérée (RuntimeException, Error, etc.) sur n'importe
     * quel thread du process, pour qu'on puisse la tracer dans logcat au lieu
     * d'avoir un kill silencieux du process suivi de "Application ne fonctionne pas".
     */
    private void installGlobalCrashHandler() {
        try {
            final Thread.UncaughtExceptionHandler previous =
                    Thread.getDefaultUncaughtExceptionHandler();
            Thread.setDefaultUncaughtExceptionHandler((t, e) -> {
                try {
                    Log.e(TAG, "💥 CRASH non géré sur thread '" + t.getName()
                            + "' : " + e.getClass().getSimpleName() + " - " + e.getMessage(), e);
                } catch (Throwable ignored) {}
                if (previous != null) {
                    try { previous.uncaughtException(t, e); } catch (Throwable ignored) {}
                }
            });
        } catch (Throwable ignored) {}
    }

    /**
     * Initialise et démarre le planificateur de battement de cœur toutes les 60 secondes (1 minute).
     */
    private void startHeartbeatChain() {
        if (heartbeatScheduler == null || heartbeatScheduler.isShutdown()) {
            heartbeatScheduler = Executors.newSingleThreadScheduledExecutor(r -> {
                Thread t = new Thread(r, "BoitierHeartbeat");
                t.setDaemon(true);
                return t;
            });
            // Démarre immédiatement (0) puis toutes les 60 secondes.
            // On enveloppe dans un try/catch pour ne JAMAIS laisser une exception
            // remonter au scheduler, sinon il s'arrête définitivement.
            heartbeatScheduler.scheduleAtFixedRate(() -> {
                try {
                    // 1) On vérifie l'état MQTT AVANT d'envoyer, sinon le heartbeat
                    //    serait perdu silencieusement et personne ne saurait que
                    //    le boîtier est en réalité déconnecté.
                    checkMqttWatchdog();
                    sendHeartbeat();
                    refreshWakelock();
                } catch (Throwable t) {
                    Log.e(TAG, "Heartbeat tick : exception non fatale : " + t.getMessage());
                }
            }, 0, 60, TimeUnit.SECONDS);
            Log.i(TAG, "❤️ Chaîne de Heartbeat sur IP LAN initialisée (Chaque minute).");
        }
    }

    /**
     * Renouvelle le WakeLock avant qu'il n'expire (on l'a pris avec un timeout de 8 h).
     */
    private void refreshWakelock() {
        try {
            if (wakeLock != null) {
                if (wakeLock.isHeld()) wakeLock.release();
                wakeLock.acquire(WAKELOCK_TIMEOUT_MS);
            }
        } catch (Throwable ignored) {}
    }

    /**
     * Watchdog MQTT.
     *
     * Paho gère déjà la reconnexion automatique. Mais dans certains cas (réseau
     * down trop longtemps, exception interne dans le thread reconnect, broker
     * qui refuse temporairement les connexions au boot, etc.) le client peut
     * rester définitivement déconnecté.
     *
     * Ici, à chaque cycle de heartbeat (= toutes les 60 s) on vérifie l'état.
     * Si on est déconnecté pendant MQTT_WATCHDOG_THRESHOLD cycles d'affilée
     * (~3 min), on force une réinitialisation complète du MqttManager. C'est
     * ce qui garantit que le "subscriber" reste connecté sur la durée, même
     * après un reboot box ou une coupure réseau prolongée.
     */
    private void checkMqttWatchdog() {
        try {
            // ====== PARTIE 1 : connexion TCP/CONNACK ======
            if (!MqttManager.isConnected()) {
                mqttDisconnectedCycles++;
                Log.w(TAG, "⚠️ MQTT déconnecté (cycle " + mqttDisconnectedCycles
                        + "/" + MQTT_WATCHDOG_THRESHOLD + ").");
                if (mqttDisconnectedCycles >= MQTT_WATCHDOG_THRESHOLD) {
                    Log.e(TAG, "🔁 Watchdog : réinitialisation forcée du MqttManager.");
                    mqttDisconnectedCycles = 0;
                    mqttSilentCycles = 0;
                    try {
                        MqttManager.init(getApplicationContext());
                        MqttManager.setListener((topic, message) ->
                                new Handler(Looper.getMainLooper())
                                        .post(() -> traiterCommandeMqtt(message, topic)));
                    } catch (Throwable t) {
                        Log.e(TAG, "Réinit MQTT échouée : " + t.getMessage());
                    }
                }
                return; // pas la peine de tester le silence si on est déjà déconnecté
            }

            if (mqttDisconnectedCycles > 0) {
                Log.i(TAG, "✅ MQTT reconnecté (après " + mqttDisconnectedCycles + " cycles).");
            }
            mqttDisconnectedCycles = 0;

            // ====== PARTIE 2 : self-ping pour détecter le "publish OK / subscribe mort" ======
            // C'est le SCÉNARIO QUE TU AS OBSERVÉ HIER : heartbeat partait mais
            // les commandes MQTT n'arrivaient plus.
            //
            // Étapes :
            //   a) On publie un self-ping sur maison/selfping/<ip> auquel on est abonné.
            //   b) S'il revient, lastInboundAt est mis à jour côté MqttManager.
            //   c) Si lastInboundAt n'a pas bougé depuis > INBOUND_SILENCE_MAX_MS
            //      pendant MQTT_SILENCE_THRESHOLD cycles consécutifs, on considère
            //      la session zombie et on force un reconnect complet.
            MqttManager.selfPing();

            long silenceMs = MqttManager.getMillisSinceLastInbound();
            if (silenceMs > INBOUND_SILENCE_MAX_MS) {
                mqttSilentCycles++;
                Log.w(TAG, "🤐 Aucun inbound MQTT depuis " + (silenceMs / 1000)
                        + " s (cycle silencieux " + mqttSilentCycles
                        + "/" + MQTT_SILENCE_THRESHOLD + ").");
                if (mqttSilentCycles >= MQTT_SILENCE_THRESHOLD) {
                    Log.e(TAG, "💀 Session MQTT zombie détectée : subscribe mort alors "
                            + "que isConnected()=true. Force-reconnect.");
                    mqttSilentCycles = 0;
                    try {
                        MqttManager.forceReconnect();
                        // Réinstalle le listener au cas où la nouvelle init() ne
                        // verrait pas le précédent (statique mais on est défensif).
                        MqttManager.setListener((topic, message) ->
                                new Handler(Looper.getMainLooper())
                                        .post(() -> traiterCommandeMqtt(message, topic)));
                    } catch (Throwable t) {
                        Log.e(TAG, "forceReconnect échec : " + t.getMessage());
                    }
                }
            } else {
                if (mqttSilentCycles > 0) {
                    Log.i(TAG, "✅ Inbound MQTT revenu (silence rompu).");
                }
                mqttSilentCycles = 0;
            }
        } catch (Throwable t) {
            Log.e(TAG, "checkMqttWatchdog : " + t.getMessage());
        }
    }

    /**
     * Prépare et publie le message de battement de cœur sur MQTT.
     */
    private void sendHeartbeat() {
        try {
            String myLanIp = getLanIp();

            // Si l'IP LAN n'est pas encore disponible (ex: Wifi en cours de connexion),
            // on attend le prochain cycle pour éviter d'envoyer un topic vide ou erroné.
            if (myLanIp == null || myLanIp.equals("Indisponible") || myLanIp.isEmpty()) {
                Log.w(TAG, "⚠️ IP LAN indisponible pour le Heartbeat. Report au prochain cycle.");
                return;
            }

            // Génération du topic unique basé sur l'IP LAN ex: maison/heartbeat/192.168.1.50
            String topic = String.format(HEARTBEAT_TOPIC_TEMPLATE, myLanIp);

            JSONObject payload = new JSONObject();
            payload.put("status", "ONLINE");
            payload.put("mac_lan", getLanMacFromSystemProperties());
            payload.put("ip_lan", myLanIp);
            payload.put("datetime", sdf.format(new Date()));

            MqttHelper.sendMqtt(payload, topic);
            Log.d(TAG, "❤️ Heartbeat envoyé avec succès sur : " + topic);
        } catch (Exception e) {
            Log.e(TAG, "❌ Échec d'envoi du Heartbeat : " + e.getMessage());
        }
    }

    private void fermerApplication(String packageName) {
        try {
            Intent intent = new Intent(android.provider.Settings.ACTION_APPLICATION_DETAILS_SETTINGS);
            intent.setData(android.net.Uri.parse("package:" + packageName));
            intent.addFlags(Intent.FLAG_ACTIVITY_NEW_TASK);
            startActivity(intent);

            new Handler(Looper.getMainLooper()).postDelayed(() -> {
                try {
                    AccessibilityNodeInfo rootNode = getRootInActiveWindow();
                    if (rootNode == null) return;

                    List<AccessibilityNodeInfo> stopNodes = rootNode.findAccessibilityNodeInfosByText("Forcer l'arrêt");
                    if (stopNodes == null || stopNodes.isEmpty()) {
                        stopNodes = rootNode.findAccessibilityNodeInfosByText("Force stop");
                    }
                    if (stopNodes == null) return;

                    for (AccessibilityNodeInfo node : stopNodes) {
                        if (node == null) continue;
                        if (node.isClickable() && node.isEnabled()) {
                            node.performAction(AccessibilityNodeInfo.ACTION_CLICK);

                            new Handler(Looper.getMainLooper()).postDelayed(() -> {
                                try {
                                    AccessibilityNodeInfo confirmNode = getRootInActiveWindow();
                                    if (confirmNode == null) return;
                                    List<AccessibilityNodeInfo> okNodes = confirmNode.findAccessibilityNodeInfosByText("OK");
                                    if (okNodes == null) return;
                                    for (AccessibilityNodeInfo ok : okNodes) {
                                        if (ok == null) continue;
                                        ok.performAction(AccessibilityNodeInfo.ACTION_CLICK);
                                        performGlobalAction(GLOBAL_ACTION_BACK);
                                    }
                                } catch (Throwable t) {
                                    Log.e(TAG, "Confirm fermeture : " + t.getMessage());
                                }
                            }, 500);
                        }
                    }
                } catch (Throwable t) {
                    Log.e(TAG, "Fermeture appli : " + t.getMessage());
                }
            }, 1200);
        } catch (Exception e) {
            Log.e(TAG, "Erreur fermeture sans root : " + e.getMessage());
        }
    }

    private void executerSequenceNavigation() {
        Handler handler = new Handler(Looper.getMainLooper());
        Log.i(TAG, "🚀 Démarrage séquence : OK -> BAS -> GAUCHE -> OK");

        executerShell("input keyevent 23");

        handler.postDelayed(() -> {
            executerShell("input keyevent 20");
            Log.d(TAG, "Action : BAS");

            handler.postDelayed(() -> {
                executerShell("input keyevent 21");
                Log.d(TAG, "Action : GAUCHE");

                handler.postDelayed(() -> {
                    executerShell("input keyevent 23");
                    cliquerSurElementFocus();
                    Log.i(TAG, "✅ Séquence terminée");
                    sendMqttStatus("NAV_SUCCESS", "OK-BAS-GAUCHE-OK effectué", TARGET_MAC, GENERAL_TOPIC);
                }, 500);

            }, 500);

        }, 500);
    }

    private void cliquerSurElementFocus() {
        try {
            AccessibilityNodeInfo rootNode = getRootInActiveWindow();
            if (rootNode != null) {
                AccessibilityNodeInfo focusedNode = rootNode.findFocus(AccessibilityNodeInfo.FOCUS_INPUT);
                if (focusedNode == null) {
                    focusedNode = rootNode.findFocus(AccessibilityNodeInfo.FOCUS_ACCESSIBILITY);
                }
                if (focusedNode != null) {
                    focusedNode.performAction(AccessibilityNodeInfo.ACTION_CLICK);
                }
            }
        } catch (Throwable t) {
            Log.e(TAG, "cliquerSurElementFocus : " + t.getMessage());
        }
    }

    private void traiterCommandeMqtt(String commande, String topic) {
        if (commande == null) return;
        try {
            commande = commande.trim();
            if (commande.isEmpty()) return;

            Log.d(TAG, "Ordre reçu : " + commande + " topic : " + topic);
            String cmdUpper = commande.toUpperCase();

            if (cmdUpper.startsWith("PID:")) {
                String pkg = commande.substring(4).trim();
                String pid = getPidOf(pkg);
                sendMqttStatus("PID_INFO", "PID de " + pkg + " : " + pid, TARGET_MAC, topic);
                return;
            }

            // ⚠️ Doit être traité AVANT le switch car le switch ne matche que des
            // chaînes exactes ("OPEN:" sans suffixe).
            if (cmdUpper.startsWith("OPEN:")) {
                String toOpen = commande.substring(5).trim();
                ouvrirApplication(toOpen, topic);
                return;
            }

            // Format: PID_<commande shell complète>, ex: PID_pidof com.netflix.ninja
            if (cmdUpper.startsWith("PID_")) {
                String pidCommand = commande.substring(4).trim();
                String result = get_pid(pidCommand);
                sendMqttStatus("PID_RAW", "Commande " + pidCommand + " => " + result, TARGET_MAC, topic);
                return;
            }

            if (cmdUpper.startsWith("NAME:")) {
                String pkg = commande.substring(5).trim();
                ouvrirApplication(pkg, topic);
                return;
            }

            if (cmdUpper.startsWith("K:")) {
                try {
                    String keyStr = commande.substring(2).trim();
                    int keyCode = Integer.parseInt(keyStr);
                    String fullCmd = "input keyevent " + keyCode;
                    executerShell(fullCmd);
                    Log.i(TAG, "Touche simulée : " + keyCode);
                } catch (Exception e) {
                    Log.e(TAG, "Erreur format touche : " + e.getMessage());
                }
                return;
            }

            switch (cmdUpper) {
            case "ARRET":
                sendMqttStatus("Arrêt", "Fermeture demandée", TARGET_MAC, topic);
                // ⚠️ NE PAS faire System.exit(0) : Android l'interprète comme un crash
                // → "Application ne fonctionne pas, patientez". On arrête proprement.
                new Handler(Looper.getMainLooper()).postDelayed(this::stopServiceProprement, 1000);
                break;
            case "ADB":
                sendMqttStatus("Relance Distante", "adbapp", TARGET_MAC, topic);
                executerSequenceNavigation();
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
                fermerApplication("com.mvas.stb.emu.pro");
                break;
            case "STB":
                String amCommand = "am start -n com.mvas.stb.emu.pro/com.mvas.stbemu.activities.MainActivity";
                executerShell(amCommand);
                break;
            case "PIDOF":
                String pid = getPidOf("com.mvas.stb.emu.pro");
                sendMqttStatus("PID_INFO", "PID de STBEMU : " + pid, TARGET_MAC, topic);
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
            default:
                Log.d(TAG, "Commande non reconnue : " + commande);
                break;
            }
        } catch (Throwable t) {
            // Aucune commande MQTT ne doit pouvoir tuer le service
            Log.e(TAG, "❌ Exception traitement commande : " + t.getMessage(), t);
            try {
                sendMqttStatus("CMD_ERROR", "Erreur traitement : " + t.getMessage(), TARGET_MAC, topic);
            } catch (Throwable ignored) {}
        }
    }

    /**
     * Arrêt "soft" du service.
     *
     * ⚠️ On NE FAIT PLUS disableSelf() : ça désactivait l'AccessibilityService
     * dans les paramètres système, et il fallait alors aller le réactiver à la
     * main dans Paramètres > Accessibilité après chaque commande ARRET. Pire,
     * le BootReceiver ne pouvait plus le relancer après reboot.
     *
     * Ici on se contente de retirer la notification foreground. Le service
     * d'accessibilité reste "armé" et continuera de tourner / être relancé
     * automatiquement par le système.
     */
    private void stopServiceProprement() {
        try {
            if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.N) {
                stopForeground(STOP_FOREGROUND_REMOVE);
            } else {
                stopForeground(true);
            }
        } catch (Throwable ignored) {}
    }

    /**
     * Exécute une commande shell SANS bloquer le service.
     *
     * Avant : Runtime.getRuntime().exec(cmd) sans rien faire des streams →
     * le buffer stdout/stderr du process se remplissait, le process se figait
     * indéfiniment et gardait le file descriptor → fuite + freeze.
     *
     * Maintenant : on draine stdout/stderr dans des threads daemon courts
     * et on ferme tout proprement.
     */
    private void executerShell(final String cmd) {
        if (cmd == null || cmd.isEmpty()) return;
        Thread t = new Thread(() -> {
            Process process = null;
            try {
                process = Runtime.getRuntime().exec(cmd);
                drainSilently(process.getInputStream());
                drainSilently(process.getErrorStream());
                process.waitFor();
                Log.i(TAG, "Shell exécute : " + cmd);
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
                while (is.read(buf) >= 0) { /* on jette */ }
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
            // Drain stderr pour ne pas bloquer le process si pidof écrit dessus.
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

    private int getAppPid(String packageName) {
        try {
            ActivityManager am = (ActivityManager) getSystemService(Context.ACTIVITY_SERVICE);
            if (am != null) {
                List<ActivityManager.RunningAppProcessInfo> runningProcesses = am.getRunningAppProcesses();
                if (runningProcesses != null) {
                    for (ActivityManager.RunningAppProcessInfo processInfo : runningProcesses) {
                        if (processInfo.processName.equals(packageName)) {
                            return processInfo.pid;
                        }
                    }
                }
            }
        } catch (Throwable ignored) {}
        return -1;
    }

    /**
     * Lance une application en multi-stratégie pour contourner TCL Guard / TCL Smart Manager
     * qui bloque le démarrage d'apps "en arrière-plan" depuis un service.
     *
     * Ordre des tentatives :
     *   1. startActivity(Intent)         → marche sur TV non verrouillée
     *   2. monkey -p <pkg> -c LAUNCHER 1 → le launcher monkey est traité comme
     *                                       une interaction utilisateur par TCL,
     *                                       il passe au travers du blocage auto-start.
     *   3. am start -n <pkg>/<Activity>  → dernier recours, via shell.
     *
     * Chaque tentative est asynchrone : on n'attend pas la fin avant de tester
     * la suivante (donc on lance les 3 en cascade avec un petit délai). Au pire
     * c'est l'app qui se réordonne au premier plan.
     */
    private void ouvrirApplication(final String packageName, final String TOPIC) {
        if (packageName == null || packageName.trim().isEmpty()) {
            sendMqttStatus("APP_LAUNCH_ERROR", "packageName vide", TARGET_MAC, TOPIC);
            return;
        }
        final String pkg = packageName.trim();

        // --- Stratégie 1 : Intent classique (marche dans 80 % des cas) ---
        boolean intentLaunched = false;
        try {
            Intent intent = getPackageManager().getLaunchIntentForPackage(pkg);
            if (intent != null) {
                intent.addFlags(Intent.FLAG_ACTIVITY_NEW_TASK);
                intent.addFlags(Intent.FLAG_ACTIVITY_REORDER_TO_FRONT);
                intent.addFlags(Intent.FLAG_ACTIVITY_SINGLE_TOP);
                startActivity(intent);
                intentLaunched = true;
                Log.i(TAG, "▶️ Stratégie 1 (Intent) tentée pour " + pkg);
            }
        } catch (Throwable e) {
            Log.w(TAG, "Stratégie 1 Intent KO pour " + pkg + " : " + e.getMessage());
        }

        // --- Stratégie 2 : monkey (bypass TCL Guard auto-start) ---
        // monkey simule une interaction utilisateur, donc TCL Guard ne le bloque
        // pas. On le lance dans tous les cas après 800 ms : si l'Intent a marché,
        // monkey se contentera de remettre l'app devant.
        new Handler(Looper.getMainLooper()).postDelayed(() -> {
            executerShell("monkey -p " + pkg
                    + " -c android.intent.category.LAUNCHER 1");
            Log.i(TAG, "▶️ Stratégie 2 (monkey) tentée pour " + pkg);
        }, 800);

        // --- Stratégie 3 : am start résolu par cmd package (dernier recours) ---
        // Utile pour les apps qui n'ont pas de catégorie LAUNCHER (apps système TCL).
        new Handler(Looper.getMainLooper()).postDelayed(() -> {
            executerShell("am start --user 0 -a android.intent.action.MAIN "
                    + "-c android.intent.category.LAUNCHER " + pkg);
            Log.i(TAG, "▶️ Stratégie 3 (am start) tentée pour " + pkg);
        }, 1800);

        sendMqttStatus(
                "MESSAGE_RECU",
                "APP_LAUNCH_" + (intentLaunched ? "SUCCESS" : "FALLBACK") + "__" + pkg,
                TARGET_MAC, TOPIC);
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
            data.put("datetime", sdf.format(new Date()));
            data.put("mac_lan", getLanMacFromSystemProperties());
            data.put("ip_wan", cachedWanIp);
            data.put("IP_LAN", getLanIp());

            MqttHelper.sendMqtt(data, TOPIC_unique);
            Log.i(TAG, "🚀 MQTT Envoyé : " + action);
        } catch (Exception e) {
            Log.e(TAG, "❌ Erreur envoi MQTT : " + e.getMessage());
        }
    }

    /**
     * ⚠️ CETTE MÉTHODE EST APPELÉE SUR LE MAIN THREAD ET TRÈS SOUVENT.
     *
     * Règles d'or :
     *   1. On filtre IMMÉDIATEMENT les events qui ne nous intéressent pas
     *      (sinon ANR garanti après quelques minutes de TV).
     *   2. On ne fait JAMAIS un scan d'arbre directement ici. On délègue à
     *      accessibilityHandler (HandlerThread dédié).
     *   3. On throttle pour ne pas relancer 50 scans pour la même fenêtre.
     */
    @Override
    public void onAccessibilityEvent(AccessibilityEvent event) {
        try {
            if (event == null) return;
            if (event.getEventType() != AccessibilityEvent.TYPE_WINDOW_STATE_CHANGED) return;

            // Throttle : maximum un scan par seconde
            long now = System.currentTimeMillis();
            if (now - lastAccessibilityScanMs < ACCESSIBILITY_THROTTLE_MS) return;
            lastAccessibilityScanMs = now;

            // Filtre rapide par package : le popup "débogage USB" vient toujours
            // de SystemUI ou des Settings. Inutile de scanner Netflix, YouTube, etc.
            CharSequence pkg = event.getPackageName();
            if (pkg == null) return;
            String p = pkg.toString();
            if (!p.equals("com.android.systemui")
                    && !p.equals("android")
                    && !p.contains("settings")) {
                return;
            }

            // Tout le travail lourd est délégué au worker thread
            if (accessibilityHandler != null) {
                accessibilityHandler.post(this::scanForAdbPopup);
            }
        } catch (Throwable t) {
            // Aucun event ne doit pouvoir tuer le service
            Log.e(TAG, "onAccessibilityEvent : " + t.getMessage());
        }
    }

    /**
     * Cherche le popup ADB et le valide. Tourne sur le worker thread, JAMAIS
     * sur le main thread (un scan d'arbre peut prendre plusieurs centaines de ms).
     */
    private void scanForAdbPopup() {
        AccessibilityNodeInfo rootNode = null;
        try {
            rootNode = getRootInActiveWindow();
            if (rootNode == null) return;
            List<AccessibilityNodeInfo> nodes = rootNode.findAccessibilityNodeInfosByText("débogage USB");
            if (nodes == null || nodes.isEmpty()) {
                nodes = rootNode.findAccessibilityNodeInfosByText("USB debugging");
            }
            if (nodes != null && !nodes.isEmpty()) {
                Log.d(TAG, "🎯 Popup ADB détecté ! Autorisation...");
                gererPopupAdb(rootNode);
            }
        } catch (Throwable t) {
            Log.e(TAG, "scanForAdbPopup : " + t.getMessage());
        } finally {
            // Recyclage des nodes pour éviter les fuites mémoire (recommandé < API 33).
            if (rootNode != null) {
                try { rootNode.recycle(); } catch (Throwable ignored) {}
            }
        }
    }

    private void gererPopupAdb(AccessibilityNodeInfo node) {
        try {
            List<AccessibilityNodeInfo> checkBoxes = node.findAccessibilityNodeInfosByText("Toujours autoriser");
            if (checkBoxes == null || checkBoxes.isEmpty()) {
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

            String[] boutonsCibles = {"Autoriser", "Allow", "OK", "Accepter"};
            for (String texte : boutonsCibles) {
                List<AccessibilityNodeInfo> buttons = node.findAccessibilityNodeInfosByText(texte);
                if (buttons == null) continue;
                for (AccessibilityNodeInfo btn : buttons) {
                    if (btn == null) continue;
                    if (btn.isClickable() && btn.isEnabled()) {
                        btn.performAction(AccessibilityNodeInfo.ACTION_CLICK);
                        sendMqttStatus("ADB_AUTHORIZED", "Clé RSA acceptée", TARGET_MAC, GENERAL_TOPIC);
                        return;
                    }
                }
            }
        } catch (Throwable t) {
            Log.e(TAG, "gererPopupAdb : " + t.getMessage());
        }
    }

    @Override
    public void onInterrupt() {
        Log.w(TAG, "⚠️ Service d'accessibilité interrompu");
    }

    @Override
    public void onDestroy() {
        // Arrêt propre du planificateur de Heartbeat
        try {
            if (heartbeatScheduler != null && !heartbeatScheduler.isShutdown()) {
                heartbeatScheduler.shutdownNow();
                Log.i(TAG, "🛑 Planificateur de Heartbeat détruit");
            }
        } catch (Throwable ignored) {}

        // Arrêt du worker accessibilité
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
        super.onDestroy();
    }
}
