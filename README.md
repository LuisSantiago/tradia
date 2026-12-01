# Tradia

Panel personal de seguimiento bursátil. No ejecuta órdenes.

## Dokploy / Coolify
1. Crear proyecto Docker Compose desde este repositorio, rama main.
2. Configurar APP_USERNAME, APP_PASSWORD (larga y única), ALPACA_API_KEY y ALPACA_SECRET_KEY en variables de entorno.
3. Configurar dominio HTTPS apuntando al servicio tradia, puerto 8000. No exponer HTTP Basic por HTTP.
4. Desplegar. /health devuelve estado del proceso.
5. Conservar y respaldar volumen tradia_data.

## Android
Actions > Build Android APK > Run workflow. Descargar artefacto tradia-apk y extraer APK debug. Instalar en Android 8+. Introducir URL HTTPS y credenciales, conceder notificaciones y activar alertas. La aplicación consulta el servidor cada 30 segundos, sin FCM ni otros servicios push. Mantiene un servicio visible; Android puede suspenderlo. Si se detiene o reinicia el móvil, activar de nuevo. La contraseña se mantiene en memoria del servicio.

## Datos
Alpaca IEX, USD; cambio de referencia diario Frankfurter. Confirmar precio real del bróker. Alertas de variación 3% en 15 minutos y 5% frente al cierre previo, con supresión de duplicados durante una hora. No son recomendaciones validadas. No hay órdenes automáticas. Primera versión: sin valoración histórica diaria ni objetivos personalizados de cartera. APK debug no apta para publicación. Requiere pruebas con credenciales reales.
