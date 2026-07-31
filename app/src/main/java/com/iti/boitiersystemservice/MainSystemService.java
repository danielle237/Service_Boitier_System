package com.iti.boitiersystemservice;

import android.accessibilityservice.AccessibilityService;
import android.app.Notification;
import android.app.NotificationChannel;
import android.app.NotificationManager;
import android.content.Context;
import android.content.Intent;
import android.content.pm.ServiceInfo;
import android.net.ConnectivityManager;
import android.net.Network;
import android.net.NetworkCapabilities;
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




///////////////
import android.graphics.Bitmap;
import android.graphics.BitmapFactory;
import android.graphics.Color;
import android.graphics.PixelFormat;
import android.graphics.drawable.GradientDrawable;
import android.view.Gravity;
import android.view.WindowManager;
import android.widget.ImageView;
import android.widget.LinearLayout;
import android.widget.TextView;
import java.io.InputStream;
import java.net.HttpURLConnection;
import java.net.URL;
///

/**
 * ============================================================================
 *  GUIDE DE LECTURE DU FICHIER (pour pouvoir modifier seul sans redemander)
 * ============================================================================
 *
 *  Ce service est un AccessibilityService qui tourne en tâche de fond, démarre
 *  après le boot de la TV (voir BootReceiver), écoute des commandes MQTT et
 *  déclenche des actions (ouvrir une app, afficher un message, etc.).
 *
 *  Plan du fichier (dans l'ordre où les méthodes apparaissent) :
 *
 *   1. overlayPermissionGranted()        → vérifie une permission (voir doc juste avant)
 *   2. afficherPopupOverlayComplet()     → ancien popup (texte + image), coin haut-droite
 *   3. afficherPopupOverlay()            → ancien popup (texte seul), bas-centré
 *   4. afficherMessageAdmin()            → ⭐ LA MÉTHODE À MODIFIER pour SHOW_MESSAGE
 *                                          (position, couleurs, taille, durée, photo)
 *   5. onServiceConnected()              → tout ce qui démarre à l'allumage du service
 *   6. startHeartbeatChain() / sendHeartbeat() / checkMqttWatchdog()
 *                                        → surveillance MQTT (statut "en vie" envoyé
 *                                          périodiquement, relance auto si déconnecté)
 *   7. traiterCommandeMqtt()             → ⭐ LE "ROUTEUR" : reçoit le texte/JSON MQTT
 *                                          et décide quelle méthode appeler. C'est ICI
 *                                          qu'il faut ajouter un `if` ou un `case` pour
 *                                          créer une NOUVELLE commande.
 *   8. ouvrirApplication() / executerShell() / getPidOf() / ...
 *                                        → utilitaires (lancer une app, exécuter une
 *                                          commande shell, lire une info système)
 *   9. onAccessibilityEvent() / scanForAdbPopup() / gererPopupAdb()
 *                                        → détecte et accepte automatiquement le popup
 *                                          "Autoriser le débogage USB" au démarrage
 *  10. onLowMemory() / onTrimMemory() / libererMemoire()
 *                                        → libère de la mémoire quand Android TV le
 *                                          demande (évite d'être tué par le système)
 *
 *  📌 Pour ajouter une NOUVELLE commande MQTT (ex: "HIDE_MESSAGE", "SET_VOLUME"...) :
 *     1. Écris une méthode privée qui fait l'action (comme afficherMessageAdmin()).
 *     2. Va dans traiterCommandeMqtt() et ajoute un bloc `if` (pour du JSON avec un
 *        champ "action") ou un `case` dans le `switch` (pour un mot-clé simple).
 *     3. Appelle ta nouvelle méthode depuis ce bloc.
 *
 *  📌 Pour changer l'apparence du message SHOW_MESSAGE (couleur, position, taille,
 *     durée par défaut) : tout se passe dans afficherMessageAdmin() plus bas, chaque
 *     ligne modifiable est marquée d'un commentaire "👉".
 * ============================================================================
 */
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

    // 🐛 CORRECTIF "coupure internet longue = reprise lente" (branche V9_aziz) : sans ça,
    // la reconnexion MQTT ne dépend que du polling en aveugle (backoff/watchdog toutes les
    // 60s). Ce callback réagit dès qu'Android signale qu'un réseau redevient disponible,
    // pour retenter MqttManager.init() immédiatement au lieu d'attendre le prochain cycle.
    private ConnectivityManager.NetworkCallback networkCallback;

    private int mqttDisconnectedCycles = 0;
    private static final int MQTT_WATCHDOG_THRESHOLD = 3;

    // 🐛 NOUVEAU (branche V9_aziz) : évite d'afficher le popup "connexion perdue" à
    // chaque cycle watchdog (60s) tant que la coupure dure — un seul popup par épisode
    // de coupure, plus un popup "rétabli" à la reconnexion. Voir checkMqttWatchdog().
    private volatile boolean popupCoupureAffiche = false;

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


    ////////////popup

    /**
     * SYSTEM_ALERT_WINDOW est une permission "spéciale" depuis Android 6.0 :
     * la déclarer dans le manifest ne suffit PAS, il faut aussi qu'elle soit
     * accordée (Settings.canDrawOverlays). Sans Activity dans l'app pour
     * lancer l'écran ACTION_MANAGE_OVERLAY_PERMISSION, l'accord doit se faire
     * une fois via ADB :
     *   adb shell appops set com.iti.boitiersystemservice SYSTEM_ALERT_WINDOW allow
     * Sans ça, windowManager.addView() lève une SecurityException qui était
     * jusqu'ici avalée silencieusement par le catch(Throwable) → le popup ne
     * s'affichait jamais, sans aucun symptôme visible.
     *
     * Depuis API 26, on préfère TYPE_ACCESSIBILITY_OVERLAY : ce type de fenêtre
     * est accordé nativement à tout AccessibilityService lié (BIND_ACCESSIBILITY_SERVICE),
     * donc cette vérification n'est plus utile que pour le repli TYPE_PHONE (API < 26).
     */
    private boolean overlayPermissionGranted() {
        if (Build.VERSION.SDK_INT < Build.VERSION_CODES.M) return true;
        try {
            return android.provider.Settings.canDrawOverlays(this);
        } catch (Throwable t) {
            Log.e(TAG, "Erreur vérification permission overlay : " + t.getMessage());
            return false;
        }
    }

    /**
     * 🖋️ Mise en forme "par caractère" façon éditeur de texte : accepte un peu de
     * HTML dans le titre/message pour souligner, mettre en gras/italique, changer
     * la couleur OU LA TAILLE d'un seul mot au lieu de tout le texte. Balises
     * supportées :
     *   <b>gras</b>  <i>italique</i>  <u>souligné</u>  <font color="#FFD700">coloré</font>
     *   <span style="font-size:22px">plus grand</span>   <br> pour un saut de ligne
     *
     * Exemple dans le JSON SHOW_MESSAGE :
     *   "message": "Ahmed est <u>attendu</u>. <span style=\"font-size:24px\">Urgent</span> !"
     *
     * ⚠️ Pourquoi un traitement à part pour la taille : Html.fromHtml() (le
     * parseur HTML léger d'Android) sait lire <b>/<i>/<u>/<font color> nativement,
     * mais IGNORE totalement le "font-size" en CSS inline — il n'existe aucune
     * balise standard qu'il comprenne pour une taille de police arbitraire. On
     * repère donc nous-mêmes les <span style="font-size:...px"> avec une regex
     * AVANT d'appeler Html.fromHtml, on convertit chaque morceau en HTML "normal"
     * séparément, puis on colle un AbsoluteSizeSpan par-dessus à la bonne position.
     *
     * Si le texte ne contient aucune balise, il s'affiche normalement (aucun effet de bord).
     * En cas de HTML mal formé, on affiche le texte brut plutôt que de planter.
     */
    private CharSequence formaterTexteRiche(String texte) {
        if (texte == null) return "";
        try {
            android.text.SpannableStringBuilder builder = new android.text.SpannableStringBuilder();
            java.util.regex.Pattern sizePattern = java.util.regex.Pattern.compile(
                    "<span[^>]*style=\"[^\"]*font-size\\s*:\\s*(\\d+(?:\\.\\d+)?)px[^\"]*\"[^>]*>(.*?)</span>",
                    java.util.regex.Pattern.DOTALL | java.util.regex.Pattern.CASE_INSENSITIVE);
            java.util.regex.Matcher matcher = sizePattern.matcher(texte);

            float density = getResources().getDisplayMetrics().density;
            int lastEnd = 0;
            while (matcher.find()) {
                // Texte normal AVANT ce segment à taille spéciale : traité par Html.fromHtml
                if (matcher.start() > lastEnd) {
                    String before = texte.substring(lastEnd, matcher.start());
                    builder.append(android.text.Html.fromHtml(before, android.text.Html.FROM_HTML_MODE_LEGACY));
                }

                // 👉 la valeur "px" venant de l'éditeur web est traitée comme du "sp"
                // (même unité que text_size), pas du vrai pixel — pour rester cohérent
                // avec le reste du réglage de taille de l'app.
                float sizeSp = Float.parseFloat(matcher.group(1));
                int sizePx = (int) (sizeSp * density);
                String innerHtml = matcher.group(2);

                int spanStart = builder.length();
                builder.append(android.text.Html.fromHtml(innerHtml, android.text.Html.FROM_HTML_MODE_LEGACY));
                int spanEnd = builder.length();
                if (spanEnd > spanStart) {
                    builder.setSpan(new android.text.style.AbsoluteSizeSpan(sizePx),
                            spanStart, spanEnd, android.text.Spanned.SPAN_EXCLUSIVE_EXCLUSIVE);
                }
                lastEnd = matcher.end();
            }
            // Reste du texte après le dernier segment à taille spéciale (ou tout le
            // texte si aucun <span style="font-size:..."> n'a été trouvé).
            if (lastEnd < texte.length()) {
                builder.append(android.text.Html.fromHtml(texte.substring(lastEnd), android.text.Html.FROM_HTML_MODE_LEGACY));
            }
            return builder;
        } catch (Throwable t) {
            Log.w(TAG, "HTML invalide dans le message, affichage brut : " + t.getMessage());
            return texte;
        }
    }

    private void afficherPopupOverlayComplet(String message, String imageUrl) {
        taskExecutor.execute(() -> {
            Bitmap bitmap = null;
            if (imageUrl != null && !imageUrl.trim().isEmpty()) {
                try {
                    URL url = new URL(imageUrl);
                    HttpURLConnection connection = (HttpURLConnection) url.openConnection();
                    connection.setDoInput(true);
                    connection.setConnectTimeout(5000);
                    connection.setReadTimeout(5000);
                    connection.connect();
                    InputStream input = connection.getInputStream();
                    bitmap = BitmapFactory.decodeStream(input);
                } catch (Throwable t) {
                    Log.e(TAG, "Erreur chargement image popup : " + t.getMessage());
                }
            }

            final Bitmap finalBitmap = bitmap;

            new Handler(Looper.getMainLooper()).post(() -> {
                try {
                    WindowManager windowManager = (WindowManager) getSystemService(WINDOW_SERVICE);
                    if (windowManager == null) return;

                    // 1. Conteneur principal
                    LinearLayout container = new LinearLayout(this);
                    container.setOrientation(LinearLayout.VERTICAL);
                    container.setGravity(Gravity.CENTER);
                    container.setPadding(35, 25, 35, 25);

                    GradientDrawable bg = new GradientDrawable();
                    bg.setColor(Color.parseColor("#E61E1E1E")); // Fond sombre semi-transparent
                    bg.setCornerRadius(20f);
                    container.setBackground(bg);

                    // 2. Image optionnelle
                    if (finalBitmap != null) {
                        ImageView imageView = new ImageView(this);
                        int imageSizePx = (int) (180 * getResources().getDisplayMetrics().density);
                        LinearLayout.LayoutParams imgParams = new LinearLayout.LayoutParams(imageSizePx, imageSizePx);
                        imgParams.setMargins(0, 0, 0, 15);
                        imageView.setLayoutParams(imgParams);
                        imageView.setScaleType(ImageView.ScaleType.FIT_CENTER);
                        imageView.setImageBitmap(finalBitmap);
                        container.addView(imageView);
                    }

                    // 3. Texte (largeur plafonnée pour forcer le retour à la ligne au lieu
                    // de s'étaler hors écran sur les messages longs)
                    TextView textView = new TextView(this);
                    textView.setText(message);
                    textView.setTextColor(Color.WHITE);
                    textView.setTextSize(16f);
                    textView.setGravity(Gravity.CENTER);
                    textView.setMaxWidth((int) (getResources().getDisplayMetrics().widthPixels * 0.8f));
                    container.addView(textView);

                    // 4. TYPES & FLAGS CORRIGÉS POUR ACCESSIBILITY SERVICE (CRITIQUE)
                    int layoutFlag;
                    if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.O) {
                        // ⚡ UTILISER TYPE_ACCESSIBILITY_OVERLAY (Permis nativement pour AccessibilityService)
                        layoutFlag = WindowManager.LayoutParams.TYPE_ACCESSIBILITY_OVERLAY;
                    } else {
                        layoutFlag = WindowManager.LayoutParams.TYPE_PHONE;
                    }

                    WindowManager.LayoutParams params = new WindowManager.LayoutParams(
                            WindowManager.LayoutParams.WRAP_CONTENT,
                            WindowManager.LayoutParams.WRAP_CONTENT,
                            layoutFlag,
                            WindowManager.LayoutParams.FLAG_NOT_FOCUSABLE
                                    | WindowManager.LayoutParams.FLAG_NOT_TOUCHABLE
                                    | WindowManager.LayoutParams.FLAG_KEEP_SCREEN_ON
                                    | WindowManager.LayoutParams.FLAG_LAYOUT_IN_SCREEN,
                            PixelFormat.TRANSLUCENT
                    );

                    params.gravity = Gravity.TOP | Gravity.END;
                    params.x = 50;
                    params.y = 50;

                    // 5. Injection dans le WindowManager
                    windowManager.addView(container, params);
                    Log.i(TAG, "📺 Overlay (Texte + Image) affiché avec succès !");

                    // 6. Retrait automatique après 20s
                    new Handler(Looper.getMainLooper()).postDelayed(() -> {
                        try {
                            if (container.isAttachedToWindow()) {
                                windowManager.removeView(container);
                                Log.i(TAG, "🗑️ Overlay retiré après 20s");
                            }
                        } catch (Throwable t) {
                            Log.e(TAG, "Erreur suppression overlay : " + t.getMessage());
                        }
                    }, 20_000L);

                } catch (Throwable t) {
                    Log.e(TAG, "💥 Erreur crash WindowManager : " + t.getMessage(), t);
                }
            });
        });
    }
    ///////////////
    private void afficherPopupOverlay(String message) {
        // TYPE_ACCESSIBILITY_OVERLAY (API 26+) est autorisé nativement pour un
        // AccessibilityService lié, sans besoin de SYSTEM_ALERT_WINDOW. Ce n'est
        // que le repli TYPE_PHONE (pré-O) qui a encore besoin de la permission.
        boolean useAccessibilityOverlay = Build.VERSION.SDK_INT >= Build.VERSION_CODES.O;
        if (!useAccessibilityOverlay && !overlayPermissionGranted()) {
            Log.e(TAG, "🚫 Popup annulé : permission SYSTEM_ALERT_WINDOW non accordée (voir adb appops)");
            sendMqttStatus("OVERLAY_PERMISSION_MISSING", "Overlay bloqué : permission SYSTEM_ALERT_WINDOW manquante", TARGET_MAC, GENERAL_TOPIC);
            return;
        }
        // L'instanciation et la manipulation des vues DOIVENT se faire sur le Main Looper
        new Handler(Looper.getMainLooper()).post(() -> {
            try {
                WindowManager windowManager = (WindowManager) getSystemService(WINDOW_SERVICE);
                if (windowManager == null) return;

                // 1. Création de la vue (TextView stylisé)
                TextView popupView = new TextView(this);
                popupView.setText(message);
                popupView.setTextColor(Color.WHITE);
                popupView.setTextSize(18f);
                popupView.setPadding(40, 25, 40, 25);
                popupView.setBackgroundColor(Color.parseColor("#CC000000")); // Noir semi-transparent
                popupView.setGravity(Gravity.CENTER);
                popupView.setMaxWidth((int) (getResources().getDisplayMetrics().widthPixels * 0.8f));

                // 2. Configuration des paramètres de fenêtre Overlay
                int layoutFlag = useAccessibilityOverlay
                        ? WindowManager.LayoutParams.TYPE_ACCESSIBILITY_OVERLAY
                        : WindowManager.LayoutParams.TYPE_PHONE;

                WindowManager.LayoutParams params = new WindowManager.LayoutParams(
                        WindowManager.LayoutParams.WRAP_CONTENT,
                        WindowManager.LayoutParams.WRAP_CONTENT,
                        layoutFlag,
                        // NOT_FOCUSABLE permet de laisser passer les clics vers le fond
                        WindowManager.LayoutParams.FLAG_NOT_FOCUSABLE
                                | WindowManager.LayoutParams.FLAG_KEEP_SCREEN_ON
                                | WindowManager.LayoutParams.FLAG_LAYOUT_IN_SCREEN,
                        PixelFormat.TRANSLUCENT
                );

                // Positionnement (milieu bas du bureau/écran)
                params.gravity = Gravity.BOTTOM | Gravity.CENTER_HORIZONTAL;
                params.y = 100; // Marge depuis le bas

                // 3. Affichage sur l'écran
                windowManager.addView(popupView, params);
                Log.i(TAG, "📺 Popup Overlay affiché : " + message);

                // 4. Programmation de la fermeture automatique après 20 secondes (20 000 ms)
                new Handler(Looper.getMainLooper()).postDelayed(() -> {
                    try {
                        if (popupView.isAttachedToWindow()) {
                            windowManager.removeView(popupView);
                            Log.i(TAG, "🗑️ Popup Overlay retiré après 20s");
                        }
                    } catch (Throwable t) {
                        Log.e(TAG, "Erreur suppression popup : " + t.getMessage());
                    }
                }, 20_000L);

            } catch (Throwable t) {
                Log.e(TAG, "Erreur lors de l'affichage du popup Overlay : " + t.getMessage());
            }
        });
    }



    ///////////////
    /**
     * 📺 Réveille l'écran/la TV si elle est en veille (comme quand on lance une app
     * telle que YouTube : ça réveille l'écran automatiquement via startActivity()).
     * Ici on n'ouvre pas d'Activity, donc on doit le faire nous-même :
     *  1) un WakeLock "écran" temporaire (méthode dépréciée mais toujours fonctionnelle,
     *     c'est la façon la plus fiable de forcer l'allumage depuis un Service) ;
     *  2) en filet de sécurité, la même commande shell "input keyevent" que celle
     *     utilisée par la commande MQTT "K:" (KEYCODE_WAKEUP = 224).
     * Peut être appelée seule (ex: nouvelle commande MQTT "WAKE_TV") ou avant
     * d'afficher un message pour être sûr qu'il soit vu.
     */
    @SuppressWarnings("deprecation")
    private void reveillerEcran() {
        try {
            PowerManager pm = (PowerManager) getSystemService(Context.POWER_SERVICE);
            if (pm != null && !pm.isInteractive()) {
                PowerManager.WakeLock screenWakeLock = pm.newWakeLock(
                        PowerManager.SCREEN_BRIGHT_WAKE_LOCK
                                | PowerManager.ACQUIRE_CAUSES_WAKEUP
                                | PowerManager.ON_AFTER_RELEASE,
                        "Boitier::ScreenWakeTag");
                screenWakeLock.acquire(3000); // 👉 se relâche tout seul après 3s (anti-fuite mémoire)
                Log.i(TAG, "💡 Écran réveillé (WakeLock)");
            }
        } catch (Throwable t) {
            Log.e(TAG, "Erreur réveil écran (wakelock) : " + t.getMessage());
        }
        // Filet de sécurité complémentaire : simule la touche WAKEUP (224), au cas où
        // le WakeLock seul ne suffirait pas sur ce boîtier.
        executerShell("input keyevent 224");
    }

    /**
     * 🔊 Monte/baisse/coupe le volume du flux média (STREAM_MUSIC), utilisé par
     * VOL_UP / VOL_DOWN / MUTE. Contrairement à "input keyevent", AudioManager
     * ne demande AUCUNE permission spéciale : ça marche depuis une app normale.
     * direction attendue : AudioManager.ADJUST_RAISE / ADJUST_LOWER / ADJUST_TOGGLE_MUTE
     */
    private void ajusterVolume(int direction) {
        try {
            android.media.AudioManager am = (android.media.AudioManager) getSystemService(Context.AUDIO_SERVICE);
            if (am != null) {
                am.adjustStreamVolume(android.media.AudioManager.STREAM_MUSIC, direction, android.media.AudioManager.FLAG_SHOW_UI);
            }
        } catch (Throwable t) {
            Log.e(TAG, "Erreur réglage volume : " + t.getMessage());
        }
    }

    /**
     * ▶️ Envoie une touche média (play/pause, next, etc.) à l'application qui gère
     * la lecture en cours, via AudioManager.dispatchMediaKeyEvent. Comme ajusterVolume(),
     * ça ne nécessite aucune permission spéciale — contrairement à "input keyevent".
     */
    private void envoyerToucheMedia(int keyCode) {
        try {
            android.media.AudioManager am = (android.media.AudioManager) getSystemService(Context.AUDIO_SERVICE);
            if (am != null) {
                long now = android.os.SystemClock.uptimeMillis();
                am.dispatchMediaKeyEvent(new android.view.KeyEvent(now, now, android.view.KeyEvent.ACTION_DOWN, keyCode, 0));
                am.dispatchMediaKeyEvent(new android.view.KeyEvent(now, now, android.view.KeyEvent.ACTION_UP, keyCode, 0));
            }
        } catch (Throwable t) {
            Log.e(TAG, "Erreur touche média : " + t.getMessage());
        }
    }

    /**
     * ⭐ Commande MQTT SHOW_MESSAGE — prototype demandé par l'administration.
     * Affiche un rectangle avec photo (optionnelle) + titre + texte, sans lancer
     * d'Activity, pendant `durationSeconds`, puis le retire tout seul.
     *
     * Appelée depuis traiterCommandeMqtt() quand le JSON reçu contient
     * "action":"SHOW_MESSAGE". Exemple de message MQTT attendu :
     *   {
     *     "action": "SHOW_MESSAGE",
     *     "title": "Administration",
     *     "message": "Texte à afficher",
     *     "duration": 10,
     *     "image_url": "http://.../photo.jpg"   (optionnel)
     *     "text_color": "#FFD700"               (optionnel, défaut blanc)
     *     "text_size": 18                       (optionnel, en sp, défaut 16)
     *     "font": "serif"                       (optionnel, défaut "sans-serif")
     *   }
     * Valeurs possibles pour "font" : "sans-serif", "serif", "monospace",
     * "sans-serif-condensed", "sans-serif-light", "sans-serif-black", "cursive", "casual".
     *
     * @param title           texte en gras affiché au-dessus du message (peut être vide)
     * @param message         le texte principal
     * @param durationSeconds combien de temps la fenêtre reste affichée avant de disparaître
     * @param imageUrl        URL http(s) d'une image à afficher au-dessus du texte (ou null)
     * @param textColorHex    couleur du texte au format "#RRGGBB" ou "#AARRGGBB" (ou null → blanc)
     * @param textSizeSp      taille du texte du message en sp (le titre est automatiquement +2)
     * @param fontFamily      nom de police système (ou null → "sans-serif")
     */
    private void afficherMessageAdmin(String title, String message, int durationSeconds, String imageUrl,
                                       String textColorHex, float textSizeSp, String fontFamily) {
        // Voir afficherPopupOverlay() : TYPE_ACCESSIBILITY_OVERLAY ne nécessite pas
        // SYSTEM_ALERT_WINDOW pour un AccessibilityService (API 26+).
        boolean useAccessibilityOverlay = Build.VERSION.SDK_INT >= Build.VERSION_CODES.O;
        if (!useAccessibilityOverlay && !overlayPermissionGranted()) {
            Log.e(TAG, "🚫 SHOW_MESSAGE annulé : permission SYSTEM_ALERT_WINDOW non accordée (voir adb appops)");
            sendMqttStatus("OVERLAY_PERMISSION_MISSING", "Overlay bloqué : permission SYSTEM_ALERT_WINDOW manquante", TARGET_MAC, GENERAL_TOPIC);
            return;
        }

        // 📺 Contrairement à startActivity() (utilisé par ouvrirApplication), ajouter une
        // fenêtre overlay via WindowManager NE réveille PAS l'écran tout seul si la TV est
        // en veille — le message resterait donc invisible. On réveille l'écran d'abord.
        reveillerEcran();

        // Le téléchargement de la photo (ex: photo de l'enfant) se fait en arrière-plan
        taskExecutor.execute(() -> {
            Bitmap bitmap = null;
            if (imageUrl != null && !imageUrl.trim().isEmpty()) {
                try {
                    URL url = new URL(imageUrl);
                    HttpURLConnection connection = (HttpURLConnection) url.openConnection();
                    connection.setDoInput(true);
                    connection.setConnectTimeout(5000);
                    connection.setReadTimeout(5000);
                    connection.connect();
                    InputStream input = connection.getInputStream();
                    bitmap = BitmapFactory.decodeStream(input);
                } catch (Throwable t) {
                    Log.e(TAG, "Erreur chargement image SHOW_MESSAGE : " + t.getMessage());
                }
            }
            final Bitmap finalBitmap = bitmap;

            new Handler(Looper.getMainLooper()).post(() -> {
                try {
                    WindowManager windowManager = (WindowManager) getSystemService(WINDOW_SERVICE);
                    if (windowManager == null) return;

                    LinearLayout container = new LinearLayout(this);
                    container.setOrientation(LinearLayout.VERTICAL);       // 👉 HORIZONTAL si tu veux photo à côté du texte au lieu d'au-dessus
                    container.setGravity(Gravity.CENTER);
                    container.setPadding(40, 30, 40, 30);                  // 👉 espace intérieur (gauche, haut, droite, bas) en pixels

                    GradientDrawable bg = new GradientDrawable();
                    bg.setColor(Color.parseColor("#E61E1E1E"));            // 👉 COULEUR DE FOND : format #AARRGGBB (AA=opacité, RR/GG/BB=couleur)
                    bg.setCornerRadius(20f);                               // 👉 arrondi des coins (0 = coins carrés)
                    container.setBackground(bg);

                    // Fenêtre dynamique CALCULÉE SUR LE NOMBRE DE CARACTÈRES du message :
                    // plus fiable ici que WRAP_CONTENT (qui, avec ce type de fenêtre
                    // système + AccessibilityService, donnait des résultats imprévisibles
                    // sur certains appareils — boîte figée à la taille de la photo).
                    int screenWidthPx = getResources().getDisplayMetrics().widthPixels;
                    float density = getResources().getDisplayMetrics().density;
                    int maxWidthPx = (int) (screenWidthPx * 0.8f);         // 👉 largeur MAX (80% de l'écran) — jamais dépassée même pour un texte très long
                    int minWidthPx = (int) (160 * density);                // 👉 largeur MIN — évite une boîte ridiculement étroite pour "OK" par ex.

                    // 👉 avgCharWidthPx : largeur moyenne d'un caractère à 16sp, mise à
                    // l'échelle si text_size est différent (sinon la largeur estimée serait
                    // fausse pour une police plus grande/petite). Augmente 9.5f si le texte
                    // déborde encore, réduis-la si la boîte est trop large pour peu de texte.
                    float effectiveTextSize = textSizeSp > 0 ? textSizeSp : 16f;
                    float avgCharWidthPx = 9.5f * density * (effectiveTextSize / 16f);
                    int horizontalPaddingPx = 40 + 40;                     // les 40+40 du container.setPadding(...) plus bas

                    // Couleur du texte : "#RRGGBB"/"#AARRGGBB" fourni via le JSON, ou blanc
                    // par défaut si absent/invalide (ex: chaîne mal formée).
                    int textColor;
                    try {
                        textColor = (textColorHex != null && !textColorHex.trim().isEmpty())
                                ? Color.parseColor(textColorHex.trim())
                                : Color.WHITE;
                    } catch (IllegalArgumentException e) {
                        Log.w(TAG, "text_color invalide (" + textColorHex + "), utilisation du blanc par défaut");
                        textColor = Color.WHITE;
                    }

                    // Police : accepte les noms système standards ("sans-serif", "serif",
                    // "monospace", "sans-serif-condensed", etc.). Si le nom est inconnu,
                    // Typeface.create() retombe automatiquement sur la police par défaut.
                    String fontName = (fontFamily != null && !fontFamily.trim().isEmpty())
                            ? fontFamily.trim() : "sans-serif";
                    android.graphics.Typeface baseTypeface = android.graphics.Typeface.create(fontName, android.graphics.Typeface.NORMAL);
                    android.graphics.Typeface boldTypeface = android.graphics.Typeface.create(fontName, android.graphics.Typeface.BOLD);

                    // On se base sur la ligne la plus longue entre le titre et le message
                    // pour estimer la largeur nécessaire (nombre de caractères x largeur
                    // moyenne d'un caractère), puis on la plafonne entre minWidthPx et maxWidthPx.
                    // ⚠️ On retire d'abord les balises HTML (<b>, <u>, ...) du comptage, sinon
                    // elles gonfleraient artificiellement l'estimation (elles ne s'affichent pas).
                    String titleSansBalises = title != null ? title.replaceAll("<[^>]*>", "") : "";
                    String messageSansBalises = message != null ? message.replaceAll("<[^>]*>", "") : "";
                    String longestText = (titleSansBalises.length() > messageSansBalises.length()) ? titleSansBalises : messageSansBalises;
                    int estimatedTextWidthPx = (int) (longestText.length() * avgCharWidthPx) + horizontalPaddingPx;
                    int windowWidthPx = Math.max(minWidthPx, Math.min(maxWidthPx, estimatedTextWidthPx));

                    if (finalBitmap != null) {
                        ImageView imageView = new ImageView(this);
                        int imageSizePx = (int) (140 * density); // 👉 140 = taille de la photo en dp (agrandis/réduis ce chiffre)
                        LinearLayout.LayoutParams imgParams = new LinearLayout.LayoutParams(imageSizePx, imageSizePx);
                        imgParams.setMargins(0, 0, 0, 12);                 // 👉 marge sous la photo (avant le texte)
                        imageView.setLayoutParams(imgParams);
                        imageView.setScaleType(ImageView.ScaleType.FIT_CENTER); // FIT_CENTER = garde les proportions ; CENTER_CROP = remplit le carré en rognant
                        imageView.setImageBitmap(finalBitmap);
                        container.addView(imageView);
                    }

                    if (title != null && !title.trim().isEmpty()) {
                        TextView titleView = new TextView(this);
                        titleView.setText(formaterTexteRiche(title));      // 👉 accepte <b>/<i>/<u>/<font color="..."> pour styler un mot précis
                        titleView.setTextColor(textColor);                 // 👉 couleur venant du JSON ("text_color"), blanc par défaut
                        titleView.setTextSize(effectiveTextSize + 2f);     // titre légèrement plus grand que le message
                        titleView.setTypeface(boldTypeface);               // police venant du JSON ("font"), en gras pour le titre
                        titleView.setGravity(Gravity.CENTER);
                        titleView.setPadding(0, 0, 0, 10);
                        titleView.setMaxWidth(windowWidthPx);
                        container.addView(titleView);
                    }

                    TextView messageView = new TextView(this);
                    messageView.setText(formaterTexteRiche(message));      // 👉 accepte <b>/<i>/<u>/<font color="..."> pour styler un mot précis
                    messageView.setTextColor(textColor);                   // 👉 couleur venant du JSON ("text_color"), blanc par défaut
                    messageView.setTextSize(effectiveTextSize);            // 👉 taille venant du JSON ("text_size"), 16sp par défaut
                    messageView.setTypeface(baseTypeface);                 // 👉 police venant du JSON ("font"), "sans-serif" par défaut
                    messageView.setGravity(Gravity.CENTER);
                    messageView.setMaxWidth(windowWidthPx);               // même largeur que la fenêtre (calculée sur le nombre de caractères)
                    messageView.setMaxLines(10);                          // 👉 nombre de lignes max avant "..." (augmente si tes messages sont très longs)
                    messageView.setEllipsize(android.text.TextUtils.TruncateAt.END);
                    container.addView(messageView);

                    int layoutFlag = useAccessibilityOverlay
                            ? WindowManager.LayoutParams.TYPE_ACCESSIBILITY_OVERLAY
                            : WindowManager.LayoutParams.TYPE_PHONE;

                    // La fenêtre a maintenant une largeur FIXE calculée sur le nombre de
                    // caractères (windowWidthPx) au lieu de WRAP_CONTENT : un message court
                    // donne une petite boîte, un message long l'élargit jusqu'à maxWidthPx.
                    WindowManager.LayoutParams params = new WindowManager.LayoutParams(
                            windowWidthPx,                              // 👉 largeur = f(nombre de caractères), voir le calcul plus haut
                            WindowManager.LayoutParams.WRAP_CONTENT,    // la hauteur, elle, suit le contenu normalement
                            layoutFlag,
                            // NOT_FOCUSABLE + NOT_TOUCHABLE : le cast/la vidéo en cours ne sont jamais interrompus
                            WindowManager.LayoutParams.FLAG_NOT_FOCUSABLE
                                    | WindowManager.LayoutParams.FLAG_NOT_TOUCHABLE
                                    | WindowManager.LayoutParams.FLAG_KEEP_SCREEN_ON
                                    | WindowManager.LayoutParams.FLAG_LAYOUT_IN_SCREEN,
                            PixelFormat.TRANSLUCENT
                    );
                    // 👉 POSITION À L'ÉCRAN : combine Gravity.TOP/BOTTOM/CENTER_VERTICAL avec
                    // Gravity.LEFT/RIGHT/CENTER_HORIZONTAL (ex: Gravity.TOP | Gravity.END = coin haut-droite)
                    params.gravity = Gravity.BOTTOM | Gravity.CENTER_HORIZONTAL;
                    params.y = 80; // 👉 marge depuis le bord (bas ici) en pixels — augmente pour l'éloigner du bord

                    windowManager.addView(container, params);
                    Log.i(TAG, "📢 SHOW_MESSAGE affiché : " + title + " / " + message);

                    long durationMs = Math.max(1, durationSeconds) * 1000L;
                    new Handler(Looper.getMainLooper()).postDelayed(() -> {
                        try {
                            if (container.isAttachedToWindow()) {
                                windowManager.removeView(container);
                                Log.i(TAG, "🗑️ SHOW_MESSAGE retiré après " + durationSeconds + "s");
                            }
                        } catch (Throwable t) {
                            Log.e(TAG, "Erreur suppression SHOW_MESSAGE : " + t.getMessage());
                        }
                    }, durationMs);

                } catch (Throwable t) {
                    Log.e(TAG, "Erreur affichage SHOW_MESSAGE : " + t.getMessage());
                }
            });
        });
    }

    /// /////////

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

        // Diagnostic overlay : sur API 26+ les popups utilisent TYPE_ACCESSIBILITY_OVERLAY
        // (pas besoin de SYSTEM_ALERT_WINDOW). Sur API < 26 seulement, la permission
        // classique doit être accordée une fois via :
        //   adb shell appops set com.iti.boitiersystemservice SYSTEM_ALERT_WINDOW allow
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.O) {
            Log.i(TAG, "✅ Overlay via TYPE_ACCESSIBILITY_OVERLAY (aucune permission spéciale requise)");
        } else {
            boolean overlayOk = overlayPermissionGranted();
            Log.i(TAG, (overlayOk ? "✅" : "🚫") + " Permission SYSTEM_ALERT_WINDOW accordée : " + overlayOk);
        }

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

        registerNetworkCallback();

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

    /**
     * 🐛 CORRECTIF "coupure internet longue = reprise lente" (branche V9_aziz) : réagit
     * dès qu'Android signale qu'un réseau redevient disponible (onAvailable), pour
     * retenter MqttManager.init() tout de suite au lieu d'attendre le prochain cycle de
     * backoff/watchdog (jusqu'à 60-180s de latence sinon). Sans effet si déjà connecté
     * (MqttManager.init() est un no-op dans ce cas, voir MqttManager.java).
     * Nécessite la permission ACCESS_NETWORK_STATE (voir AndroidManifest.xml).
     */
    private void registerNetworkCallback() {
        try {
            ConnectivityManager cm = (ConnectivityManager) getSystemService(Context.CONNECTIVITY_SERVICE);
            if (cm == null) return;

            networkCallback = new ConnectivityManager.NetworkCallback() {
                @Override
                public void onAvailable(Network network) {
                    Log.i(TAG, "🌐 Réseau redevenu disponible, tentative de reconnexion MQTT immédiate.");
                    if (!MqttManager.isConnected()) {
                        taskExecutor.execute(() -> {
                            try {
                                MqttManager.init(getApplicationContext());
                                MqttManager.setListener((topic, message) ->
                                        new Handler(Looper.getMainLooper()).post(() -> traiterCommandeMqtt(message, topic)));
                            } catch (Throwable t) {
                                Log.e(TAG, "Erreur reconnexion sur NetworkCallback : " + t.getMessage());
                            }
                        });
                    }
                }
            };
            cm.registerDefaultNetworkCallback(networkCallback);
            Log.i(TAG, "✅ NetworkCallback enregistré (reprise MQTT réactive).");
        } catch (Throwable t) {
            Log.e(TAG, "Erreur enregistrement NetworkCallback : " + t.getMessage());
        }
    }

    private void unregisterNetworkCallback() {
        try {
            if (networkCallback != null) {
                ConnectivityManager cm = (ConnectivityManager) getSystemService(Context.CONNECTIVITY_SERVICE);
                if (cm != null) cm.unregisterNetworkCallback(networkCallback);
                networkCallback = null;
            }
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

    /**
     * 🐛 NOUVEAU (branche V9_aziz) : distingue "pas d'internet du tout" de "internet OK
     * mais serveur (broker MQTT) injoignable", en s'appuyant sur la validation de
     * connectivité d'Android (NET_CAPABILITY_VALIDATED). C'est le même mécanisme
     * qu'utilise Android pour afficher/enlever le petit "!" ou "pas d'internet" sous une
     * connexion WiFi dans les réglages système : Android a lui-même vérifié un accès
     * internet réel (pas juste un lien local vers le routeur/modem), donc pas besoin
     * qu'on fasse nos propres requêtes de test.
     *
     * @return true si Android considère qu'il y a un accès internet validé.
     */
    private boolean internetValide() {
        try {
            ConnectivityManager cm = (ConnectivityManager) getSystemService(Context.CONNECTIVITY_SERVICE);
            if (cm == null) return false;
            Network network = cm.getActiveNetwork();
            if (network == null) return false;
            NetworkCapabilities caps = cm.getNetworkCapabilities(network);
            return caps != null && caps.hasCapability(NetworkCapabilities.NET_CAPABILITY_VALIDATED);
        } catch (Throwable t) {
            return false;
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
            // 🐛 CORRECTIF "coupure internet longue = le service ne revient jamais"
            // (branche V9_aziz) : après le tout premier redémarrage déclenché par ce
            // watchdog (bloc plus bas), MqttManager.isInitializing reste bloqué à `true`
            // tant que le thread de reconnexion n'a pas réussi — même s'il reste figé sur
            // un appel client.connect() qui ne revient jamais. Ce watchdog seul ne peut
            // alors plus rien détecter (isConnected() reste juste "false" indéfiniment,
            // sans jamais redéclencher de nouvelle tentative). forceResetIfStuck() ne fait
            // rien en fonctionnement normal ; il ne débloque que si une tentative est
            // réellement figée depuis plus de 2 minutes.
            MqttManager.forceResetIfStuck();

            if (MqttManager.isConnected()) {
                mqttDisconnectedCycles = 0;
                // 🐛 NOUVEAU (branche V9_aziz) : popup de confirmation affiché une seule
                // fois, seulement si on sortait d'une coupure déjà signalée à l'écran
                // (évite un popup "rétabli" à chaque cycle sain habituel).
                if (popupCoupureAffiche) {
                    popupCoupureAffiche = false;
                    afficherPopupOverlay("✅ Connected");
                }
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
            //
            // 🐛 NOUVEAU (branche V9_aziz) : afficherPopupOverlay() N'EST PAS un Toast —
            // c'est une fenêtre WindowManager (TYPE_ACCESSIBILITY_OVERLAY), déjà utilisée
            // ailleurs dans ce fichier (SHOW_MESSAGE) sans le risque d'ANR ci-dessus. Elle
            // se ferme TOUTE SEULE après 20s (voir afficherPopupOverlay()), donc rien à
            // gérer pour la faire disparaître. Affichée UNE SEULE FOIS par coupure (pas à
            // chaque cycle de 60s tant que la coupure dure) grâce à popupCoupureAffiche.
            if (!popupCoupureAffiche) {
                popupCoupureAffiche = true;
                // 🐛 NOUVEAU (branche V9_aziz) : message différent selon la cause réelle,
                // voir internetValide() ci-dessus.
                String messageCoupure = internetValide()
                        ? "⚠️ Internet OK, server unreachable"
                        : "⚠️ No internet connection";
                afficherPopupOverlay(messageCoupure);
            }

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

            // 🐛 CORRECTIF "IP change = plus aucune commande reçue" (branche V9_aziz) : le
            // topic de commandes MQTT ("maison/ip/<ip>") est nommé d'après l'IP locale,
            // souscrite une seule fois à la connexion (voir MqttManager.subscribeToTopics).
            // Si le DHCP change l'IP sans faire tomber la connexion TCP au broker, on
            // restait sourd aux commandes pour toujours. On compare donc l'IP courante à
            // chaque heartbeat (60s) et on resouscrit au bon topic si elle a changé.
            MqttManager.refreshSubscriptionIfIpChanged(currentLanIp);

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

    /**
     * ⭐ ROUTEUR DE COMMANDES : appelé à chaque message MQTT reçu (voir
     * MqttManager.setListener(...) dans onServiceConnected()). C'est ici qu'on
     * décide quelle action lancer selon le contenu du message.
     *
     * Deux styles de commandes coexistent dans ce fichier :
     *  - JSON avec un champ "action"  → ex: {"action":"SHOW_MESSAGE", ...}
     *    (voir le bloc `if (commande.startsWith("{"))` juste en dessous)
     *  - mot-clé texte simple          → ex: "STATUS", "YOUTUBE", "PID:com.xxx"
     *    (voir les `if (cmdUpper.startsWith(...))` et le `switch (cmdUpper)` plus bas)
     *
     * 📌 Pour ajouter une commande JSON (recommandé, plus lisible) :
     *   if ("MA_COMMANDE".equalsIgnoreCase(action)) {
     *       // récupère tes champs : json.optString("champ", "valeur_par_defaut")
     *       maMethode(...);
     *       return;
     *   }
     *
     * 📌 Pour ajouter une commande mot-clé simple, ajoute un `case` dans le
     * `switch (cmdUpper)` plus bas (ex: case "MA_COMMANDE": maMethode(); break;).
     */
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

            /*if (cmdUpper.startsWith("POPUP:")) {
                String msg = commande.substring(6).trim();
                afficherPopupOverlay(msg);
                sendMqttStatus("POPUP", "Popup affiché : " + msg, TARGET_MAC, topic);
                return;
            }*/
            // Si le message MQTT commence par "{", on tente de le lire comme du JSON
            // (sinon on continue plus bas avec les commandes mot-clé simples).
            if (commande.startsWith("{")) {
                try {
                    JSONObject json = new JSONObject(commande);
                    String action = json.optString("action", "");

                    if ("SHOW_MESSAGE".equalsIgnoreCase(action)) {
                        // optString("champ", "valeur si absent du JSON") : jamais de crash
                        // si le serveur oublie un champ, on utilise juste une valeur par défaut.
                        String title = json.optString("title", "Administration");
                        String message = json.optString("message", "");
                        int duration = json.optInt("duration", 10);
                        // "image_url" optionnel : ex. photo de l'enfant à afficher avec le message
                        String imgUrl = json.optString("image_url", null);
                        // 👉 Personnalisation optionnelle de l'apparence du texte, tout via MQTT :
                        String textColor = json.optString("text_color", null);   // ex: "#FFD700"
                        float textSize = (float) json.optDouble("text_size", 16.0); // en sp
                        String font = json.optString("font", null);              // ex: "serif", "monospace"
                        afficherMessageAdmin(title, message, duration, imgUrl, textColor, textSize, font);
                        // On prévient immédiatement le serveur qu'on a traité l'ordre (ne prouve
                        // pas que la fenêtre est déjà visible à l'écran, juste que l'ordre est lancé).
                        sendMqttStatus("SHOW_MESSAGE", "Message affiché (" + duration + "s) : " + message, TARGET_MAC, topic);
                        return;
                    }

                    if (commande.contains("popup")) {
                        String text = json.optString("text", "");
                        String imgUrl = json.optString("image_url", null);

                        afficherPopupOverlayComplet(text, imgUrl);
                        sendMqttStatus("POPUP", "Popup JSON affiché", TARGET_MAC, topic);
                        return;
                    }

                    // ⚠️ DANGER : exécute N'IMPORTE QUELLE commande shell envoyée dans "cmd".
                    // C'est un accès total au boîtier pour quiconque peut publier sur ce topic
                    // MQTT — protège le broker (TLS + ACL par topic), ne laisse pas traîner les
                    // identifiants MQTT en clair dans des scripts/messages partagés.
                    // Exemple : {"action":"SHELL","cmd":"input keyevent 3"}
                    if ("SHELL".equalsIgnoreCase(action)) {
                        String shellCmd = json.optString("cmd", "");
                        if (!shellCmd.trim().isEmpty()) {
                            executerShell(shellCmd.trim());
                            sendMqttStatus("SHELL", "Commande shell exécutée : " + shellCmd, TARGET_MAC, topic);
                        } else {
                            Log.w(TAG, "SHELL reçu sans champ 'cmd'");
                        }
                        return;
                    }
                } catch (Exception e) {
                    Log.e(TAG, "JSON invalide : " + e.getMessage());
                }
            }

            if (cmdUpper.startsWith("OPEN:")) {
                ouvrirApplication(commande.substring(5).trim(), topic);
                return;
            }

            // ⚡ Fermeture générique d'une application par son package, ex : "CLOSE:com.google.android.youtube.tv"
            // Utilise "am force-stop" (rapide, marche pour la plupart des apps).
            // Si l'app ignore force-stop (rare), on peut se rabattre sur fermerApplication() comme pour FSTB.
            if (cmdUpper.startsWith("CLOSE:")) {
                String pkgToClose = commande.substring(6).trim();
                if (!pkgToClose.isEmpty()) {
                    executerShell("am force-stop " + pkgToClose);
                    sendMqttStatus("APP_CLOSED", "Application fermée : " + pkgToClose, TARGET_MAC, topic);
                } else {
                    Log.e(TAG, "CLOSE: package manquant");
                }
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
                case "WAKE_TV":
                    // 👉 commande de test isolée pour reveillerEcran() (voir plus haut),
                    // sans afficher de message — utile pour vérifier que ça marche seul.
                    reveillerEcran();
                    sendMqttStatus("WAKE_TV", "Réveil écran demandé", TARGET_MAC, topic);
                    break;
                // ================================================================
                // 🎮 TOUCHES NOMMÉES — équivalents pratiques de "K:<code>" pour ne
                // pas avoir à retenir les numéros. Toutes suivent le même modèle :
                //   case "NOM": executerShell("input keyevent CODE"); sendMqttStatus(...); break;
                //
                // 📌 Pour ajouter une touche qui n'est pas dans la liste, cherche son
                // "KEYCODE_..." sur https://developer.android.com/reference/android/view/KeyEvent
                // (le numéro est indiqué dans la doc de la constante), puis copie un des
                // blocs ci-dessous en changeant le nom du case et le numéro.
                //
                // Quelques codes courants pour référence rapide :
                //   3=HOME  4=BACK  19=UP  20=DOWN  21=LEFT  22=RIGHT  23=OK/CENTER
                //   24=VOL+  25=VOL-  26=POWER  82=MENU  85=PLAY/PAUSE  164=MUTE
                //   164=MUTE  187=RECENTS (multitâche)  223=SLEEP  224=WAKEUP
                // ================================================================
                // ⚠️ IMPORTANT : "input keyevent" via Runtime.exec() ne fonctionne PAS
                // depuis une app normale (non-système, non-root) : ça demande la permission
                // système INJECT_EVENTS, réservée à ADB shell / apps système. La commande
                // s'exécutait "sans erreur visible" (on ignore le code de sortie), d'où le
                // faux positif : le MQTT confirmait alors que rien ne se passait à l'écran.
                // Solution : utiliser les API natives de l'AccessibilityService / AudioManager
                // ci-dessous, qui ne nécessitent AUCUNE permission spéciale.
                case "HOME":
                    performGlobalAction(GLOBAL_ACTION_HOME);
                    sendMqttStatus("HOME", "Retour à l'accueil demandé", TARGET_MAC, topic);
                    break;
                case "BACK":
                    performGlobalAction(GLOBAL_ACTION_BACK);
                    sendMqttStatus("BACK", "Retour arrière demandé", TARGET_MAC, topic);
                    break;
                case "UP":
                case "DOWN":
                case "LEFT":
                case "RIGHT":
                case "OK":
                    // Le pad directionnel n'a d'équivalent GLOBAL_ACTION_DPAD_* que depuis
                    // Android 13 (API 33). En dessous, il n'existe PAS de méthode fiable
                    // sans root/app système pour simuler une vraie touche D-pad : le shell
                    // "input keyevent" échouera silencieusement comme avant.
                    if (Build.VERSION.SDK_INT >= 33) {
                        int action;
                        switch (cmdUpper) {
                            case "UP": action = GLOBAL_ACTION_DPAD_UP; break;
                            case "DOWN": action = GLOBAL_ACTION_DPAD_DOWN; break;
                            case "LEFT": action = GLOBAL_ACTION_DPAD_LEFT; break;
                            case "RIGHT": action = GLOBAL_ACTION_DPAD_RIGHT; break;
                            default: action = GLOBAL_ACTION_DPAD_CENTER; break;
                        }
                        performGlobalAction(action);
                        sendMqttStatus(cmdUpper, "Navigation D-pad envoyée", TARGET_MAC, topic);
                    } else {
                        Log.w(TAG, cmdUpper + " ignoré : nécessite Android 13+ ou un accès root (voir commentaire).");
                        sendMqttStatus(cmdUpper, "Non supporté sur cette version d'Android (root requis)", TARGET_MAC, topic);
                    }
                    break;
                case "MENU":
                    // Pas d'équivalent GLOBAL_ACTION pour "Menu" : tentative best-effort,
                    // fonctionnera seulement si l'app tourne en root/système.
                    executerShell("input keyevent 82");
                    sendMqttStatus("MENU", "Menu demandé (best-effort, peut ne rien faire sans root)", TARGET_MAC, topic);
                    break;
                case "VOL_UP":
                    ajusterVolume(android.media.AudioManager.ADJUST_RAISE);
                    sendMqttStatus("VOL_UP", "Volume +", TARGET_MAC, topic);
                    break;
                case "VOL_DOWN":
                    ajusterVolume(android.media.AudioManager.ADJUST_LOWER);
                    sendMqttStatus("VOL_DOWN", "Volume -", TARGET_MAC, topic);
                    break;
                case "MUTE":
                    ajusterVolume(android.media.AudioManager.ADJUST_TOGGLE_MUTE);
                    sendMqttStatus("MUTE", "Muet demandé", TARGET_MAC, topic);
                    break;
                case "POWER":
                    // Pas d'API app-level pour éteindre réellement l'écran sans root/admin
                    // d'appareil. On ouvre le dialogue power natif (best-effort).
                    performGlobalAction(GLOBAL_ACTION_POWER_DIALOG);
                    sendMqttStatus("POWER", "Menu power ouvert (best-effort, ne met pas en veille directement)", TARGET_MAC, topic);
                    break;
                case "PLAYPAUSE":
                    envoyerToucheMedia(android.view.KeyEvent.KEYCODE_MEDIA_PLAY_PAUSE);
                    sendMqttStatus("PLAYPAUSE", "Lecture/Pause demandée", TARGET_MAC, topic);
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

    /**
     * 🐛 CORRIGÉ : avant, CHAQUE appel à executerShell() créait 3 threads bruts
     * et illimités (le thread principal + 2 threads "drain" pour stdout/stderr
     * via drainSilently()), sans passer par le pool borné taskExecutor. Avec les
     * touches nommées (UP/DOWN/LEFT/RIGHT/OK/...) qui peuvent arriver très vite
     * en rafale (navigation à distance), ça pouvait créer des dizaines de threads
     * en quelques secondes — exactement le risque d'ANR documenté sur taskExecutor
     * plus haut (chaque thread = 256 Ko-1 Mo de RAM rien que pour sa pile).
     *
     * Désormais executerShell() passe par le pool borné (max 3 threads AU TOTAL,
     * partagés avec les autres tâches courtes de l'app), et on vide stdout/stderr
     * séquentiellement sur c²e même thread (pas de threads "drain" séparés) : les
     * commandes utilisées ici ("input keyevent", "am start", "pidof"...) produisent
     * peu ou pas de sortie, donc aucun risque réel de blocage.
     */
    private void executerShell(final String cmd) {
        if (cmd == null || cmd.isEmpty()) return;
        taskExecutor.execute(() -> {
            Process process = null;
            try {
                process = Runtime.getRuntime().exec(cmd);
                drainSansThread(process.getInputStream());
                drainSansThread(process.getErrorStream());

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
        });
    }

    /**
     * Vide un flux (stdout/stderr) SANS créer de thread séparé — lecture bloquante
     * simple sur le thread appelant. Adapté aux commandes courtes utilisées par
     * executerShell() (peu ou pas de sortie). Si un jour tu ajoutes une commande
     * qui produit BEAUCOUP de sortie sur stdout ET stderr en même temps, reviens
     * à un drain concurrent (comme drainSilently() plus bas) pour éviter un blocage.
     */
    private static void drainSansThread(final java.io.InputStream is) {
        if (is == null) return;
        byte[] buf = new byte[1024];
        try {
            while (is.read(buf) >= 0) {}
        } catch (Throwable ignored) {
        } finally {
            try { is.close(); } catch (Throwable ignored) {}
        }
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

        unregisterNetworkCallback();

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