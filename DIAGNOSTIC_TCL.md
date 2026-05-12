# Diagnostic TCL Guard / Auto-start manager

Ce document explique comment vérifier en ADB que chacun des 4 problèmes
n'arrive plus, et comment whitelister manuellement l'app sur les TV TCL si
TCL Guard la bloque encore après le déploiement du fix.

Prérequis : `adb connect <ip_de_la_tv>:5555` réussi, débogage USB / réseau
activé sur la TV.

---

## 1. Le service ne redémarre pas après reboot

### Vérifier que le BootReceiver a bien été appelé

```
adb logcat -d | grep BoitierBootReceiver
```

Tu dois voir une ligne du genre :
`I BoitierBootReceiver: 📥 Reçu : android.intent.action.BOOT_COMPLETED`
suivie de `⏰ Wakeup alarm reprogrammée dans 15 min.`

### Vérifier que l'alarme de résurrection est bien programmée

```
adb shell dumpsys alarm | grep -A2 com.iti.boitiersystemservice
```

Tu dois voir une entrée `act=com.iti.boitiersystemservice.ACTION_WAKEUP`
avec un `when=` dans les 15 prochaines minutes.

### Forcer un boot pour test

```
adb reboot
adb wait-for-device
adb logcat -s BOITIER_SERVICE BoitierBootReceiver MqttManager:I
```

Au bout de 30 s tu dois voir `✅ SERVICE SYSTÈME CONNECTÉ VIA ACCESSIBILITÉ`
puis `✅ Connecté au broker MQTT à la tentative #1`.

---

## 2. Les commandes OPEN/NETFLIX/YOUTUBE échouent

Le fix utilise maintenant 3 stratégies en cascade :

1. `startActivity(Intent)`
2. `monkey -p <pkg> -c android.intent.category.LAUNCHER 1`
3. `am start --user 0 -a android.intent.action.MAIN -c LAUNCHER <pkg>`

`monkey` est traité par TCL Guard comme une interaction utilisateur,
donc il passe au travers du blocage auto-start.

### Tester depuis ADB sans MQTT

```
adb shell monkey -p com.netflix.ninja -c android.intent.category.LAUNCHER 1
adb shell monkey -p com.mvas.stb.emu.pro -c android.intent.category.LAUNCHER 1
adb shell monkey -p com.google.android.youtube.tv -c android.intent.category.LAUNCHER 1
```

Si même `monkey` ne lance pas Netflix → l'app cible elle-même est blockée
par TCL Guard. Voir section 4 pour la whitelister.

### Voir quelle stratégie a fonctionné via logcat

```
adb logcat -s BOITIER_SERVICE | grep "Stratégie"
```

Tu verras `▶️ Stratégie 1 (Intent) tentée pour com.netflix.ninja` etc.

---

## 3. L'accessibilité se désactive toute seule

### Vérifier en temps réel si elle est active

```
adb shell settings get secure enabled_accessibility_services
adb shell settings get secure accessibility_enabled
```

`enabled_accessibility_services` DOIT contenir
`com.iti.boitiersystemservice/com.iti.boitiersystemservice.MainSystemService`.
`accessibility_enabled` DOIT valoir `1`.

### Forcer son activation (si la TV est rootée)

```
adb shell settings put secure enabled_accessibility_services \
    com.iti.boitiersystemservice/com.iti.boitiersystemservice.MainSystemService
adb shell settings put secure accessibility_enabled 1
```

Sur TV non rootée, il faut aller dans
**Paramètres > Préférences appareil > Accessibilité > Boitier System > ON**.

### Surveiller à distance (sans ADB)

Le boîtier publie un heartbeat MQTT toutes les 60 s sur
`maison/heartbeat/<ip_lan>`. Côté serveur, si tu ne reçois rien pendant
plus de 90 s, c'est que l'accessibilité a été désactivée ou que le process
est mort. Le LWT MQTT publie aussi automatiquement `{"status":"OFFLINE"}`
si le client se déconnecte brutalement.

---

## 4. Whitelist TCL Guard / Smart Manager

Sur les TV TCL, va dans :

- **Paramètres > Préférences appareil > Apps > Boitier System >
  Autorisations spéciales > Démarrage automatique → ON**
- **Paramètres > Préférences appareil > Apps > Boitier System >
  Optimisation batterie → Non optimisé**

ADB équivalent (Android 6+) :

```
adb shell dumpsys deviceidle whitelist +com.iti.boitiersystemservice
```

Pour les apps que tu lances (Netflix, YouTube, STB) il faut faire la même
chose : leur autoriser le "démarrage en arrière-plan".

### Vérifier que l'app est dans la whitelist

```
adb shell dumpsys deviceidle whitelist | grep com.iti
```

---

## 9. Monitoring RAM (cause d'ANR sur TV faible mémoire)

Sur TCL TV avec 1-1.5 GB de RAM, la pression mémoire est la cause #1 d'ANR
quand on n'a touché à rien. Le GC fait des pauses qui dépassent les 5 s sur
le main thread → le système marque l'app comme non-réactive.

### Mesurer la RAM consommée par le service

```
# Total + dispo sur la TV
adb shell cat /proc/meminfo | head -5

# RAM utilisée spécifiquement par notre service (PSS en KB)
adb shell dumpsys meminfo com.iti.boitiersystemservice | head -40
```

**Repères** pour `Native Heap` + `Dalvik Heap` cumulés :
- < 50 MB    → sain
- 50-100 MB  → acceptable mais à surveiller
- > 100 MB   → fuite probable (AccessibilityNodeInfo non recyclés, threads accumulés)
- > 150 MB   → ANR imminent sur TCL 1.5 GB

### Voir si le service s'est fait kill par lmkd (Low Memory Killer)

```
adb shell dumpsys activity oom | grep -B1 -A2 com.iti
adb logcat -d | grep -i "low memory\|lmkd\|killed.*com.iti"
```

### Monitoring continu (graphique en temps réel)

```
# Toutes les 5 secondes, affiche la RAM PSS de notre service
adb shell "while true; do dumpsys meminfo com.iti.boitiersystemservice | grep TOTAL | head -1; sleep 5; done"
```

### Ce qui a été fait dans le code pour réduire la pression RAM

1. **Recyclage exhaustif des AccessibilityNodeInfo** (anciennement fuite 200-600 KB/s)
2. **onTrimMemory / onLowMemory** : libère caches + force GC en pression critique
3. **Pool de threads borné** (max 3 threads) au lieu de `new Thread()` partout
4. **Timeout 5s sur executerShell** : empêche les FDs/buffers fuités

---

## Commandes utiles de monitoring

```
# Voir le process tourner
adb shell ps -A | grep com.iti.boitiersystemservice

# Voir la conso CPU du service (doit rester sous 1-2 %)
adb shell top -n 1 | grep boitier

# Vider les logs et regarder en live
adb logcat -c && adb logcat -s BOITIER_SERVICE:* MqttManager:* BoitierBootReceiver:*

# Forcer un kill du service pour vérifier qu'il revient tout seul
adb shell am force-stop com.iti.boitiersystemservice
# Puis attendre 15 min max → l'alarme doit le relancer.
```
