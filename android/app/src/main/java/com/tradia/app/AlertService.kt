package com.tradia.app
import android.app.*
import android.content.Intent
import android.os.IBinder
import android.util.Base64
import org.json.JSONArray
import java.net.URL
import javax.net.ssl.HttpsURLConnection
import java.util.concurrent.Executors

class AlertService: Service() {
 private val worker=Executors.newSingleThreadExecutor()
 @Volatile private var generation=0
 override fun onBind(intent:Intent?):IBinder?=null
 override fun onStartCommand(intent:Intent?,flags:Int,startId:Int):Int {
  val nm=getSystemService(NotificationManager::class.java)
  nm.createNotificationChannel(NotificationChannel("service","Conexión",NotificationManager.IMPORTANCE_LOW))
  nm.createNotificationChannel(NotificationChannel("alerts","Alertas bursátiles",NotificationManager.IMPORTANCE_HIGH))
  startForeground(1,Notification.Builder(this,"service").setSmallIcon(android.R.drawable.ic_popup_sync).setContentTitle("Tradia conectado").setContentText("Monitorización de alertas").setOngoing(true).build())
  val url=intent?.getStringExtra("url") ?: return START_NOT_STICKY
  val user=intent.getStringExtra("user") ?: return START_NOT_STICKY
  val pass=intent.getStringExtra("pass") ?: return START_NOT_STICKY
  val token=++generation
  val prefs=getSharedPreferences("alerts",0)
  worker.submit {
   var cursor=prefs.getLong(url+"|"+user,0)
   while(generation==token && !Thread.currentThread().isInterrupted) {
    try {
     val conn=URL(url+"/api/alerts?after="+cursor).openConnection() as HttpsURLConnection
     conn.instanceFollowRedirects=false
     conn.connectTimeout=10000; conn.readTimeout=10000
     conn.setRequestProperty("Authorization","Basic "+Base64.encodeToString((user+":"+pass).toByteArray(),Base64.NO_WRAP))
     val data=try { JSONArray(conn.inputStream.bufferedReader().use{it.readText()}) } finally {conn.disconnect()}
     for(i in 0 until data.length()) {
      val a=data.getJSONObject(i); val id=a.getLong("id")
      nm.notify(id.toInt()+100,Notification.Builder(this,"alerts").setSmallIcon(android.R.drawable.ic_dialog_info).setContentTitle(a.getString("symbol")).setContentText(a.getString("message")).setStyle(Notification.BigTextStyle().bigText(a.getString("message"))).setAutoCancel(true).build())
      cursor=id; prefs.edit().putLong(url+"|"+user,cursor).apply()
     }
    } catch(e:Exception) { android.util.Log.w("Tradia","Alert connection failed") }
    try { Thread.sleep(30000) } catch(e:InterruptedException) { break }
   }
  }
  return START_NOT_STICKY
 }
 override fun onDestroy(){generation++;worker.shutdownNow();super.onDestroy()}
}
