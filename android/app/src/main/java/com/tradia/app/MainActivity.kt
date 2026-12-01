package com.tradia.app
import android.app.Activity
import android.os.Bundle
import android.content.Intent
import android.widget.*
import android.text.InputType
import android.Manifest
import android.os.Build

class MainActivity: Activity() {
 override fun onCreate(savedInstanceState: Bundle?) {
  super.onCreate(savedInstanceState)
  val layout=LinearLayout(this).apply { orientation=1; setPadding(48,48,48,48) }
  val url=EditText(this).apply { hint="https://tradia.tudominio.es"; inputType=InputType.TYPE_TEXT_VARIATION_URI; setText(getPreferences(0).getString("url","")) }
  val user=EditText(this).apply { hint="Usuario"; setText("admin") }
  val pass=EditText(this).apply { hint="Contraseña"; inputType=InputType.TYPE_CLASS_TEXT or InputType.TYPE_TEXT_VARIATION_PASSWORD }
  layout.addView(TextView(this).apply { text="tradia."; textSize=32f })
  listOf(url,user,pass).forEach { layout.addView(it) }
  layout.addView(Button(this).apply { text="Activar alertas"; setOnClickListener {
   val endpoint=url.text.toString().trim().trimEnd('/')
   if (!endpoint.startsWith("https://") || pass.text.isEmpty()) { Toast.makeText(this@MainActivity,"Introduce HTTPS y contraseña",Toast.LENGTH_LONG).show(); return@setOnClickListener }
   if(Build.VERSION.SDK_INT>=33 && checkSelfPermission(Manifest.permission.POST_NOTIFICATIONS)!=android.content.pm.PackageManager.PERMISSION_GRANTED) { requestPermissions(arrayOf(Manifest.permission.POST_NOTIFICATIONS),1); return@setOnClickListener }
   getPreferences(0).edit().putString("url",endpoint).apply()
   startForegroundService(Intent(this@MainActivity,AlertService::class.java).putExtra("url",endpoint).putExtra("user",user.text.toString()).putExtra("pass",pass.text.toString()))
   pass.text.clear()
  } })
  layout.addView(Button(this).apply { text="Detener alertas"; setOnClickListener { stopService(Intent(this@MainActivity,AlertService::class.java)) } })
  setContentView(layout)
 }
}
