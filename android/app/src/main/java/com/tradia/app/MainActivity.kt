package com.tradia.app
import android.app.Activity
import android.os.Bundle
import android.content.Intent
import android.net.Uri
import android.widget.*
import android.webkit.*
import android.text.InputType
import android.Manifest
import android.os.Build
import android.view.ViewGroup
import android.graphics.Color

class MainActivity: Activity() {
 private val endpoint="https://tradia.in.com.es"
 private lateinit var web: WebView
 private var pendingUser=""
 private var pendingPass=""
 private fun trusted(uri:Uri)=uri.scheme=="https" && uri.host=="tradia.in.com.es" && (uri.port==-1 || uri.port==443)
 override fun onCreate(savedInstanceState:Bundle?) {
  super.onCreate(savedInstanceState)
  val layout=LinearLayout(this).apply {orientation=1;setBackgroundColor(Color.rgb(15,17,20))}
  val bar=LinearLayout(this).apply {orientation=0;setPadding(12,8,12,8)}
  bar.addView(Button(this).apply{text="Alertas";setOnClickListener{alertSettings()}},LinearLayout.LayoutParams(0,-2,1f))
  bar.addView(Button(this).apply{text="Recargar";setOnClickListener{web.reload()}},LinearLayout.LayoutParams(0,-2,1f))
  layout.addView(bar)
  web=WebView(this).apply {
   settings.javaScriptEnabled=true
   settings.domStorageEnabled=true
   settings.allowFileAccess=false
   settings.allowContentAccess=false
   settings.mixedContentMode=WebSettings.MIXED_CONTENT_NEVER_ALLOW
   webViewClient=object:WebViewClient(){
    override fun shouldOverrideUrlLoading(view:WebView,request:WebResourceRequest):Boolean {
     if(trusted(request.url))return false
     if(request.isForMainFrame && request.url.scheme=="https")try{startActivity(Intent(Intent.ACTION_VIEW,request.url))}catch(_:Exception){}
     return true
    }
    override fun onReceivedHttpAuthRequest(view:WebView,handler:HttpAuthHandler,host:String,realm:String){
     if(host!="tradia.in.com.es"){handler.cancel();return}
     credentials("Acceder a Tradia",{u,p->handler.proceed(u,p)},{handler.cancel()})
    }
   }
   webChromeClient=object:WebChromeClient(){
    override fun onCreateWindow(view:WebView,isDialog:Boolean,isUserGesture:Boolean,resultMsg:android.os.Message):Boolean{return false}
   }
   settings.setSupportMultipleWindows(false)
  }
  layout.addView(web,LinearLayout.LayoutParams(-1,0,1f))
  setContentView(layout);web.loadUrl(endpoint)
 }
 private fun credentials(title:String,accept:(String,String)->Unit,cancel:()->Unit={}){
  val box=LinearLayout(this).apply{orientation=1;setPadding(32,16,32,8)}
  val user=EditText(this).apply{hint="Usuario";setText("admin")}
  val pass=EditText(this).apply{hint="Contraseña";inputType=InputType.TYPE_CLASS_TEXT or InputType.TYPE_TEXT_VARIATION_PASSWORD}
  box.addView(user);box.addView(pass)
  android.app.AlertDialog.Builder(this).setTitle(title).setView(box).setPositiveButton("Continuar"){_,_->accept(user.text.toString(),pass.text.toString())}.setNegativeButton("Cancelar"){_,_->cancel()}.setOnCancelListener{cancel()}.show()
 }
 private fun alertSettings(){
  android.app.AlertDialog.Builder(this).setTitle("Notificaciones").setItems(arrayOf("Activar alertas","Detener alertas")){_,i->
   if(i==1)stopService(Intent(this,AlertService::class.java))
   else credentials("Activar alertas",{u,p->pendingUser=u;pendingPass=p
    if(Build.VERSION.SDK_INT>=33 && checkSelfPermission(Manifest.permission.POST_NOTIFICATIONS)!=android.content.pm.PackageManager.PERMISSION_GRANTED)requestPermissions(arrayOf(Manifest.permission.POST_NOTIFICATIONS),1)
    else activate()
   })
  }.show()
 }
 private fun activate(){
  if(pendingPass.isNotEmpty())startForegroundService(Intent(this,AlertService::class.java).putExtra("url",endpoint).putExtra("user",pendingUser).putExtra("pass",pendingPass))
  pendingPass="";pendingUser=""
 }
 override fun onRequestPermissionsResult(requestCode:Int,permissions:Array<String>,grantResults:IntArray){
  super.onRequestPermissionsResult(requestCode,permissions,grantResults)
  if(requestCode==1){if(grantResults.firstOrNull()==android.content.pm.PackageManager.PERMISSION_GRANTED)activate() else {pendingPass="";pendingUser=""}}
 }
 override fun onBackPressed(){if(web.canGoBack())web.goBack() else super.onBackPressed()}
 override fun onDestroy(){web.destroy();super.onDestroy()}
}
