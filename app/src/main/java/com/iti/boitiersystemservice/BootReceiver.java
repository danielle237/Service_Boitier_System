package com.iti.boitiersystemservice;


import android.app.AlarmManager;
import android.app.PendingIntent;
import android.content.BroadcastReceiver;
import android.content.Context;
import android.content.Intent;
import android.os.Build;
import android.os.SystemClock;
import android.util.Log;

/**
 * Receveur multi-events :
 *   - BOOT_COMPLETED / QUICKBOOT_POWERON / LOCKED_BOOT_COMPLETED : démarrage TV
 *   - MY_PACKAGE_REPLACED : après mise à jour de l'APK
 *   - USER_PRESENT : à chaque sortie de veille (filet de sécurité)
 *   - ACTION_WAKEUP : déclenché par notre propre AlarmManager toutes les 15 min
 *                     pour ressusciter le service si TCL Guard l'a tué.
 *
 * ⚠️ Sur Android 8+, on ne peut PAS faire startService() pour un service en
 * arrière-plan. Il faut startForegroundService(), et le service DOIT appeler
 * startForeground() dans les 5 secondes sinon le système le tue (= ANR).
 *
 * Côté AccessibilityService comme le nôtre : Android l'instancie tout seul dès
 * que l'option est cochée dans Paramètres > Accessibilité. Le service n'a donc
 * pas vraiment besoin d'être "démarré" — il faut juste s'assurer que la TV
 * n'a pas tué le process. On reprogramme aussi l'alarme à chaque tick.
 */
public class BootReceiver extends BroadcastReceiver {

    private static final String TAG = "BoitierBootReceiver";
    public  static final String ACTION_WAKEUP = "com.iti.boitiersystemservice.ACTION_WAKEUP";
    private static final long   WAKEUP_INTERVAL_MS = 15L * 60L * 1000L; // 15 min

    @Override
    public void onReceive(Context context, Intent intent) {
        try {
            String action = (intent != null) ? intent.getAction() : null;
            Log.i(TAG, "📥 Reçu : " + action);

            // 1. On essaie de démarrer le service (au cas où l'AccessibilityService
            //    aurait été tué et qu'Android ne l'aurait pas encore relancé).
            try {
                Intent serviceIntent = new Intent(context, MainSystemService.class);
                if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.O) {
                    context.startForegroundService(serviceIntent);
                } else {
                    context.startService(serviceIntent);
                }
            } catch (Throwable t) {
                // Sur certaines TCL, startForegroundService est refusé hors fenêtre
                // de boot. Ce n'est pas grave : si l'accessibilité est activée,
                // Android relance le service tout seul.
                Log.w(TAG, "startService refusé (normal pour AccessibilityService) : "
                        + t.getMessage());
            }

            // 2. On (re)programme l'alarme de résurrection. C'est elle qui nous
            //    relancera dans 15 min si TCL Guard kill le process.
            scheduleWakeupAlarm(context);

        } catch (Throwable t) {
            // Aucun crash dans le receiver ou Android nous met sur liste noire.
            Log.e(TAG, "onReceive : " + t.getMessage());
        }
    }

    /**
     * Programme une alarme exact-and-allow-while-idle qui se redéclenchera
     * dans WAKEUP_INTERVAL_MS pour ressusciter le service.
     *
     * On utilise PendingIntent.FLAG_IMMUTABLE pour respecter Android 12+.
     */
    private static void scheduleWakeupAlarm(Context context) {
        try {
            AlarmManager am = (AlarmManager) context.getSystemService(Context.ALARM_SERVICE);
            if (am == null) return;

            Intent wakeup = new Intent(context, BootReceiver.class);
            wakeup.setAction(ACTION_WAKEUP);

            int flags = PendingIntent.FLAG_UPDATE_CURRENT;
            if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.M) {
                flags |= PendingIntent.FLAG_IMMUTABLE;
            }

            PendingIntent pi = PendingIntent.getBroadcast(
                    context, 0xB017, wakeup, flags);

            long triggerAt = SystemClock.elapsedRealtime() + WAKEUP_INTERVAL_MS;

            if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.M) {
                try {
                    am.setExactAndAllowWhileIdle(
                            AlarmManager.ELAPSED_REALTIME_WAKEUP, triggerAt, pi);
                } catch (SecurityException se) {
                    // Sur Android 12+ SCHEDULE_EXACT_ALARM peut être refusée par
                    // le constructeur. Fallback en alarme inexacte.
                    am.set(AlarmManager.ELAPSED_REALTIME_WAKEUP, triggerAt, pi);
                }
            } else {
                am.set(AlarmManager.ELAPSED_REALTIME_WAKEUP, triggerAt, pi);
            }
            Log.i(TAG, "⏰ Wakeup alarm reprogrammée dans 15 min.");
        } catch (Throwable t) {
            Log.e(TAG, "scheduleWakeupAlarm : " + t.getMessage());
        }
    }
}