package com.iti.boitiersystemservice;

import android.accessibilityservice.AccessibilityService;
import android.app.ActivityManager;
import android.content.Context;
import android.content.Intent;
import android.os.Handler;
import android.os.Looper;
import android.os.PowerManager;
import android.util.Log;
import android.view.accessibility.AccessibilityEvent;
import android.view.accessibility.AccessibilityNodeInfo;
import android.widget.Toast;

import com.iti.boitiersystemservice.utils.MqttHelper;
import com.iti.boitiersystemservice.utils.MqttManager;

import org.json.JSONObject;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.net.HttpURLConnection;
import java.net.InetAddress;
import java.net.NetworkInterface;
import java.net.URL;
import java.text.SimpleDateFormat;
import java.util.Collections;
import java.util.Date;
import java.util.List;
import java.util.Locale;

public class MainSystemService extends AccessibilityService {
    private static final String TAG = "BOITIER_SERVICE";
    private PowerManager.WakeLock wakeLock;
    private final SimpleDateFormat sdf = new SimpleDateFormat("yyyy-MM-dd HH:mm:ss", Locale.getDefault());
    private final String TARGET_MAC = "D9:F5:1D:A1:C6:93";
    private String cachedWanIp = "Récupération...";
    private String currentAppPackage = "Inconnu";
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

        // 1. Empêcher la veille
        PowerManager pm = (PowerManager) getSystemService(Context.POWER_SERVICE);
        if (pm != null) {
            wakeLock = pm.newWakeLock(PowerManager.PARTIAL_WAKE_LOCK, "Boitier::WakelockTag");
            wakeLock.acquire();
        }

        // 2. Initialisation MQTT
        MqttManager.init(this);
        MqttManager.setListener((topic, message) -> {
            new Handler(Looper.getMainLooper()).post(() -> traiterCommandeMqtt(message));
        });

        // 3. Premier message de test
        sendMqttStatus("Démarrage", "Service actif en mode Accessibilité", TARGET_MAC);

        Toast.makeText(this, "Service Système Activé", Toast.LENGTH_LONG).show();
    }
    private void fermerApplication(String packageName) {
        try {
            // 1. Ouvrir la page de détails de l'application (Autorisé sans root)
            Intent intent = new Intent(android.provider.Settings.ACTION_APPLICATION_DETAILS_SETTINGS);
            intent.setData(android.net.Uri.parse("package:" + packageName));
            intent.addFlags(Intent.FLAG_ACTIVITY_NEW_TASK);
            startActivity(intent);

            // 2. Attendre que la fenêtre s'affiche (délai nécessaire sur STB)
            new Handler(Looper.getMainLooper()).postDelayed(() -> {
                AccessibilityNodeInfo rootNode = getRootInActiveWindow();
                if (rootNode == null) return;

                // 3. Chercher le bouton "Forcer l'arrêt" (ou "Force stop")
                // On cherche par texte ou par ID de vue si on le connaît
                List<AccessibilityNodeInfo> stopNodes = rootNode.findAccessibilityNodeInfosByText("Forcer l'arrêt");
                if (stopNodes.isEmpty()) stopNodes = rootNode.findAccessibilityNodeInfosByText("Force stop");

                for (AccessibilityNodeInfo node : stopNodes) {
                    if (node.isClickable() && node.isEnabled()) {
                        node.performAction(AccessibilityNodeInfo.ACTION_CLICK);

                        // 4. Une boîte de dialogue de confirmation apparaît, il faut cliquer "OK"
                        new Handler(Looper.getMainLooper()).postDelayed(() -> {
                            AccessibilityNodeInfo confirmNode = getRootInActiveWindow();
                            if (confirmNode == null) return;
                            List<AccessibilityNodeInfo> okNodes = confirmNode.findAccessibilityNodeInfosByText("OK");
                            for (AccessibilityNodeInfo ok : okNodes) {
                                ok.performAction(AccessibilityNodeInfo.ACTION_CLICK);
                                // 5. Une fois cliqué, on revient en arrière pour cacher les paramètres
                                performGlobalAction(GLOBAL_ACTION_BACK);
                            }
                        }, 500);
                    }
                }
            }, 1200); // 1.2 seconde de délai pour les boîtiers parfois lents
        } catch (Exception e) {
            Log.e(TAG, "Erreur fermeture sans root : " + e.getMessage());
        }
    }
    private void executerSequenceNavigation() {
        Handler handler = new Handler(Looper.getMainLooper());

        Log.i(TAG, "🚀 Démarrage séquence : OK -> BAS -> GAUCHE -> OK");

        // 1. Premier OK
        executerShell("input keyevent 23");

        // 2. Descendre (après 500ms)
        handler.postDelayed(() -> {
            executerShell("input keyevent 20");
            Log.d(TAG, "Action : BAS");

            // 3. Gauche (après encore 500ms)
            handler.postDelayed(() -> {
                executerShell("input keyevent 21");
                Log.d(TAG, "Action : GAUCHE");

                // 4. OK Final (après encore 500ms)
                handler.postDelayed(() -> {
                    // On tente le shell, et en backup l'action de clic accessibilité
                    executerShell("input keyevent 23");
                    cliquerSurElementFocus();

                    Log.i(TAG, "✅ Séquence terminée");
                    sendMqttStatus("NAV_SUCCESS", "OK-BAS-GAUCHE-OK effectué", TARGET_MAC);
                }, 500);

            }, 500);

        }, 500);
    }

    /**
     * Méthode de secours pour cliquer sur l'élément qui a le focus
     * Utile si 'input keyevent 23' est bloqué sans root
     */
    private void cliquerSurElementFocus() {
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
    }
    private void fermerApplication_(String packageName) {
        try {
            // La commande 'am force-stop' ne demande pas de confirmation
            String cmd = "am force-stop " + packageName;
            Runtime.getRuntime().exec(cmd);

            Log.i(TAG, "🚫 Application fermée : " + packageName);
            sendMqttStatus("APP_CLOSED", packageName, TARGET_MAC);
        } catch (Exception e) {
            Log.e(TAG, "❌ Erreur lors de la fermeture : " + e.getMessage());
        }
    }

    private void traiterCommandeMqtt2(String commande) {
        Log.d(TAG, "📥 Ordre MQTT reçu : " + commande);
        Toast.makeText(this, "Ordre : " + commande, Toast.LENGTH_SHORT).show();

        if ("ARRET".equalsIgnoreCase(commande)) {
            sendMqttStatus("Arrêt", "Fermeture demandée", TARGET_MAC);
            new Handler(Looper.getMainLooper()).postDelayed(() -> System.exit(0), 1000);
        }
    }
    private void traiterCommandeMqtt(String commande) {
        Log.d(TAG, "Ordre reçu : " + commande);
        String cmdUpper = commande.toUpperCase();

        // Gestion des commandes avec paramètres (ex: PID:com.package)
        if (cmdUpper.startsWith("PID:")) {
            String pkg = commande.substring(4).trim();
            int pid = getAppPid(pkg);
            sendMqttStatus("PID_INFO", "PID de " + pkg + " : " + (pid != -1 ? pid : "Non lancé"), TARGET_MAC);
            return;
        }

        if (cmdUpper.startsWith("NAME:")) {
            String pkg = commande.substring(5).trim();
            ouvrirApplication(pkg);
            return;
        }
        // On gère les commandes de type K:23, K:4, K:19, etc.
        if (cmdUpper.startsWith("K:")) {
            try {
                // On extrait ce qu'il y a après les deux points
                String keyStr = commande.substring(2).trim(); // Récupère "23"
                int keyCode = Integer.parseInt(keyStr);
                // On construit la commande shell
                String fullCmd = "input keyevent " + keyCode;

                // On exécute
                executerShell(fullCmd);

                Log.i(TAG, "KKKKKKTouche simulée : " + keyCode);
                // Optionnel : renvoyer un statut au serveur
                // sendMqttStatus("KEY_SENT", "Code envoyé : " + keyCode, TARGET_MAC);
            } catch (Exception e) {
                Log.e(TAG, "  KKKKKKErreur format touche : " + e.getMessage());
            }
            return; // On sort de la fonction pour ne pas entrer dans le switch
        }

        // Gestion des commandes simples
        // --- AJOUT : Affichage du popup pour TOUS les messages reçus ---
        //TipDialog.show("Message reçu via MQTT : " + commande, TipDialog.TYPE.SUCCESS);
        // ---------------------------------------------------------------

        switch (cmdUpper) {
            case "ARRET":
                sendMqttStatus("Arrêt", "Fermeture demandée", TARGET_MAC);
                new Handler(Looper.getMainLooper()).postDelayed(() -> System.exit(0), 1000);

               break;
            case "ADB":
                sendMqttStatus("Relance Distante", "adbapp", TARGET_MAC);
                executerSequenceNavigation();
                break;
            case "START_TEMP":
                // Envoi en dur du broadcast pour le 3ème onglet
                //sendMqtt_("BT", "Refresh manuel", TARGET_MAC);
                //sendMqttStatus("Update", "Refresh manuel", TARGET_MAC);


                // Log d'admin pour confirmer l'envoi interne
                Log.d(TAG, "MQTT Command: Forçage Index 2 (Température)");
                break;
            case "NETFLIX":
                ouvrirApplication("com.netfix.ninja");
                sendMqttStatus("Scan Arrêté", "Le scan Bluetooth a été stoppé à distance", TARGET_MAC);
                break;
            case "VPN":
                Log.d(TAG, "VPN : " + commande);

                ouvrirApplication("com.eisvpn.client");
                break;
            case "MEDICAL":
                Log.d(TAG, " : " + commande);

                ouvrirApplication("com.kl.visionsdkdemo");
                break;
            case "CLOSE_YOUTUBE":
                // am force-stop [package]
                executerShell("am force-stop com.google.android.youtube.tv");
                sendMqttStatus("SYSTEM", "YouTube a été arrêté", TARGET_MAC);
                break;
            case "IPTV":
                Log.d(TAG, "Ordre reçiptv : " + commande);

                sendMqttStatus("IPTV", commande, TARGET_MAC);

                ouvrirApplication("com.mvas.stb.emu.pro");
                break;
            case "FSTB":
                Log.d(TAG, "Ordre reçiptv : " + commande);

                sendMqttStatus("FSTB", commande, TARGET_MAC);

                fermerApplication("com.mvas.stb.emu.pro");
                break;
            case "STB":
                Log.d(TAG, "Ordre restb : " + commande);

                // Utilise 'am start' via le shell pour lancer l'émulateur
                // C'est l'équivalent exact de ta commande ADB
                sendMqttStatus("STB", commande, TARGET_MAC);
                String amCommand = "am start -n com.mvas.stb.emu.pro/com.mvas.stbemu.activities.MainActivity";
                executerShell(amCommand);
                //executerCommandeShell("am start -n com.mvas.stb.emu.pro/com.mvas.stbemu.activities.MainActivity");
                sendMqttStatus("SHELL_CMD", "Lancement STB via am start", TARGET_MAC);
                break;

            case "PIDOF":
                sendMqttStatus("PID_INFO", "PID de STBEMU : ", TARGET_MAC);

                // Récupère le PID de l'émulateur
                String pid = getPidOf("com.mvas.stb.emu.pro");
                sendMqttStatus("PID_INFO", "PID de STBEMU : " + pid, TARGET_MAC);

                break;
            case "YOUTUBE"://com.todtv.tod

                ouvrirApplication("com.google.android.youtube.tv");
                //String packageToOpen = commande.substring(5).trim(); // Récupère ce qu'il y a après "OPEN:"

               // Process process = Runtime.getRuntime().exec(packageToOpen);
                break;
            case "TOD"://com.todtv.tod

                ouvrirApplication("com.todtv.tod");
                //String packageToOpen = commande.substring(5).trim(); // Récupère ce qu'il y a après "OPEN:"
                Log.d(TAG, "Ordre reçu tod : " + commande);

                // Process process = Runtime.getRuntime().exec(packageToOpen);
                break;
            case "ITI"://com.todtv.tod

                ouvrirApplication("com.mvas.stb.emu.pro");
                //String packageToOpen = commande.substring(5).trim(); // Récupère ce qu'il y a après "OPEN:"
                Log.d(TAG, "Ordre reçu iti : " + commande);

                // Process process = Runtime.getRuntime().exec(packageToOpen);
                break;

            case  "OPEN:" :
                String ToOpen = commande.substring(5).trim(); // Récupère ce qu'il y a après "OPEN:"
                ouvrirApplication(ToOpen);
                sendMqttStatus("lance app", commande, TARGET_MAC);

                break;
            case "PID_" :
                String pid_command= commande.substring(4).trim(); // Récupère ce qu'il y a après "OPEN:"

                get_pid(pid_command);
                sendMqttStatus("lance app", commande, TARGET_MAC);

            case "SCAN":
               // if (!isScanning) startAutoScan();
                break;
            case "SCAN2":
                //startAutoScan();
                break;
            case "STATUS":
                sendMqttStatus("Update", "Refresh manuel", TARGET_MAC);
                break;
            default:
                // Si vous recevez une commande inconnue, vous pouvez aussi l'afficher
                Log.d(TAG, "Commande non reconnue : " + commande);
                break;
        }
    }
    private void executerShell(String cmd) {
        try {
            // Exécute la commande système
            Runtime.getRuntime().exec(cmd);
            Log.i(TAG, "Shell exécute : " + cmd);
        } catch (Exception e) {
            Log.e(TAG, "Erreur Shell am start : " + e.getMessage());
        }
    }
    private void executerCommandeShell(String cmd) {
        try {
            // Exécute la commande dans le shell du boîtier
            Runtime.getRuntime().exec(cmd);
            Log.i(TAG, "🚀 Commande exécutée : " + cmd);
        } catch (Exception e) {
            Log.e(TAG, "❌ Échec shell : " + e.getMessage());
        }
    }
    private String getPidOf(String packageName) {
        try {
            // Utilise la commande pidof qui est très efficace sur Android
            Process process = Runtime.getRuntime().exec("pidof " + packageName);
            BufferedReader reader = new BufferedReader(new InputStreamReader(process.getInputStream()));
            String line = reader.readLine();

            if (line != null && !line.trim().isEmpty()) {
                return line.trim(); // Retourne le PID (ex: "1234")
            }
        } catch (Exception e) {
            Log.e(TAG, "Erreur pidof : " + e.getMessage());
        }
        return "Non lancé";
    }
    private int getAppPid(String packageName) {
        ActivityManager am = (ActivityManager) getSystemService(Context.ACTIVITY_SERVICE);
        if (am != null) {
            java.util.List<ActivityManager.RunningAppProcessInfo> runningProcesses = am.getRunningAppProcesses();
            if (runningProcesses != null) {
                for (ActivityManager.RunningAppProcessInfo processInfo : runningProcesses) {
                    // Vérifie si le nom du processus correspond au package
                    if (processInfo.processName.equals(packageName)) {
                        return processInfo.pid;
                    }
                }
            }
        }
        return -1; // Retourne -1 si l'application n'est pas trouvée
    }
    private void ouvrirApplication(String packageName) {
        try {
            Log.d(TAG, "🚀 Tentative d'ouverture de : " + packageName);

            // 1. Récupérer l'Intent de lancement officiel
            Intent intent = getPackageManager().getLaunchIntentForPackage(packageName);

            if (intent != null) {
                // FLAGS CRITIQUES pour les boîtiers et services en arrière-plan
                intent.addFlags(Intent.FLAG_ACTIVITY_NEW_TASK); // Obligatoire pour un service
                intent.addFlags(Intent.FLAG_ACTIVITY_REORDER_TO_FRONT); // Amène l'app devant
                intent.addFlags(Intent.FLAG_ACTIVITY_SINGLE_TOP); // Évite de recréer l'app si elle est déjà ouverte

                startActivity(intent);

                Log.i(TAG, "✅ Application lancée avec succès via Intent");
                sendMqttStatus("APP_LAUNCH_SUCCESS", packageName, TARGET_MAC);
            } else {
                // 2. Backup si le Launcher est introuvable (Cas rare sur STB)
                Log.e(TAG, "⚠️ Launcher introuvable, tentative via Monkey Shell...");
                Runtime.getRuntime().exec("am start  " + packageName );
            }
        } catch (Exception e) {
            Log.e(TAG, "❌ Erreur fatale au lancement : " + e.getMessage());
            sendMqttStatus("APP_LAUNCH_ERROR", e.getMessage(), TARGET_MAC);
        }
    }
    private String getBluetoothMacViaExec() {
        try {
            Process process = Runtime.getRuntime().exec("settings get secure bluetooth_address");
            BufferedReader reader = new BufferedReader(new InputStreamReader(process.getInputStream()));
            String line = reader.readLine();
            reader.close();
            process.destroy();
            return (line != null && !line.isEmpty() && !line.equalsIgnoreCase("null")) ? line.trim().toUpperCase() : "N/A";
        } catch (Exception e) { return "N/A"; }
    }

    private String getLanMacFromSystemProperties() {
        try {
            Process process = Runtime.getRuntime().exec("getprop ro.boot.mac");
            BufferedReader reader = new BufferedReader(new InputStreamReader(process.getInputStream()));
            String line = reader.readLine();
            reader.close();
            process.destroy();
            return (line != null && !line.isEmpty()) ? line.trim().toUpperCase() : "N/A";
        } catch (Exception ignored) { return "N/A"; }
    }
    private String get_pid(String commande) {
        try {
            Process process = Runtime.getRuntime().exec(commande);
            BufferedReader reader = new BufferedReader(new InputStreamReader(process.getInputStream()));
            String line = reader.readLine();
            reader.close();
            process.destroy();
            return (line != null && !line.isEmpty()) ? line.trim().toUpperCase() : "N/A";
        } catch (Exception ignored) { return "N/A"; }
    }

    private void fetchWanIp() {
        new Thread(() -> {
            try {
                URL url = new URL("https://api.ipify.org");
                HttpURLConnection conn = (HttpURLConnection) url.openConnection();
                conn.setConnectTimeout(5000);
                BufferedReader reader = new BufferedReader(new InputStreamReader(conn.getInputStream()));
                cachedWanIp = reader.readLine();
                reader.close();
            } catch (Exception e) { cachedWanIp = "Erreur WAN"; }
        }).start();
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
    private void ouvrirApplication_(String packageName) {
        try {
            Intent intent = getPackageManager().getLaunchIntentForPackage(packageName);
            if (intent != null) {
                intent.addFlags(Intent.FLAG_ACTIVITY_NEW_TASK); // Obligatoire depuis un Service
                startActivity(intent);
                Log.i(TAG, "🚀 Application lancée : " + packageName);
                sendMqttStatus("APP_OPEN", "Ouverture de " + packageName, TARGET_MAC);
            } else {
                Log.e(TAG, "❌ Application non trouvée : " + packageName);
                sendMqttStatus("APP_ERROR", "Package introuvable : " + packageName, TARGET_MAC);
            }
        } catch (Exception e) {
            Log.e(TAG, "❌ Erreur lors de l'ouverture : " + e.getMessage());
        }
    }
    private boolean isVpnActive() {
        try {
            for (NetworkInterface intf : Collections.list(NetworkInterface.getNetworkInterfaces())) {
                // "tun0" ou "ppp" sont les noms standards des interfaces VPN sous Android
                if (intf.isUp() && (intf.getName().contains("tun") || intf.getName().contains("ppp"))) {
                    return true;
                }
            }
        } catch (Exception e) {
            Log.e(TAG, "Erreur check VPN", e);
        }
        return false;
    }
    private void sendMqttStatus(String action, String detail, String bleTarget) {
        try {
            JSONObject data = new JSONObject();
            data.put("TYPE_Measure", "SYSTEM_STATUS");
            data.put("Action", action);
            data.put("Detail", detail);
            data.put("datetime", sdf.format(new Date()));
            //data.put("ble_target", bleTarget);
            data.put("mac lan", getLanMacFromSystemProperties());
            data.put("mac ", getLanMacFromSystemProperties());
            data.put("ip_wan", cachedWanIp);
            data.put("IP_LAN", getLanIp());
            data.put("IPWAN", cachedWanIp);

            MqttHelper.sendMqtt(data);
            Log.i(TAG, "🚀 MQTT Envoyé : " + action);
        } catch (Exception e) {
            Log.e(TAG, "❌ Erreur envoi MQTT : " + e.getMessage());
        }
    }

    // --- MÉTHODES OBLIGATOIRES POUR ACCESSIBILITYSERVICE ---
   /* @Override public void onAccessibilityEvent(AccessibilityEvent event) {
        // Optionnel : tu pourrais détecter des changements d'app ici
    }*/
    @Override
    public void onAccessibilityEvent(AccessibilityEvent event) {
        // On ne réagit que si l'écran change (apparition du popup)
        if (event.getEventType() == AccessibilityEvent.TYPE_WINDOW_STATE_CHANGED) {
            AccessibilityNodeInfo rootNode = getRootInActiveWindow();
            if (rootNode != null) {
                // On cherche le texte spécifique à ADB
                List<AccessibilityNodeInfo> nodes = rootNode.findAccessibilityNodeInfosByText("débogage USB");
                if (!nodes.isEmpty()) {
                    Log.d(TAG, "🎯 Popup ADB détecté ! Tentative d'autorisation...");
                    gererPopupAdb(rootNode);
                }
            }
        }
    }
    private void gererPopupAdb(AccessibilityNodeInfo node) {
        // 1. Cocher la case "Toujours autoriser" si elle existe
        List<AccessibilityNodeInfo> checkBoxes = node.findAccessibilityNodeInfosByText("Toujours autoriser");
        if (checkBoxes.isEmpty()) {
            checkBoxes = node.findAccessibilityNodeInfosByText("Always allow");
        }

        for (AccessibilityNodeInfo cb : checkBoxes) {
            if (!cb.isChecked()) {
                cb.performAction(AccessibilityNodeInfo.ACTION_CLICK);
                Log.d(TAG, "✅ Case 'Toujours autoriser' cochée");
            }
        }

        // 2. Cliquer sur le bouton "Autoriser" ou "OK"
        String[] boutonsCibles = {"Autoriser", "Allow", "OK", "Accepter"};
        for (String texte : boutonsCibles) {
            List<AccessibilityNodeInfo> buttons = node.findAccessibilityNodeInfosByText(texte);
            for (AccessibilityNodeInfo btn : buttons) {
                if (btn.isClickable() && btn.isEnabled()) {
                    btn.performAction(AccessibilityNodeInfo.ACTION_CLICK);
                    Log.i(TAG, "🚀 Débogage ADB autorisé automatiquement !");
                    sendMqttStatus("ADB_AUTHORIZED", "Clé RSA acceptée", TARGET_MAC);
                    return; // On sort dès qu'on a cliqué
                }
            }
        }
    }
    @Override public void onInterrupt() {
        Log.w(TAG, "⚠️ Service d'accessibilité interrompu");
    }

    @Override
    public void onDestroy() {
        if (wakeLock != null && wakeLock.isHeld()) {
            wakeLock.release();
        }
        super.onDestroy();
    }
}