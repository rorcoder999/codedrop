package com.codedrop.app

import android.Manifest
import android.content.ContentValues
import android.content.Context
import android.content.Intent
import android.content.pm.PackageManager
import android.media.MediaScannerConnection
import android.net.Uri
import android.net.wifi.WifiManager
import android.os.Build
import android.os.Bundle
import android.os.Environment
import android.provider.MediaStore
import android.provider.OpenableColumns
import android.webkit.MimeTypeMap
import androidx.activity.enableEdgeToEdge
import androidx.core.app.ActivityCompat
import androidx.core.content.ContextCompat
import java.io.File
import java.io.FileInputStream
import java.io.FileOutputStream

class MainActivity : TauriActivity() {
  private var multicastLock: WifiManager.MulticastLock? = null
  private val pendingSharedLock = Any()
  private val pendingSharedUris = mutableListOf<String>()
  private var pendingSharedText: String? = null

  private external fun nativeInitBridge()

  override fun onCreate(savedInstanceState: Bundle?) {
    enableEdgeToEdge()
    super.onCreate(savedInstanceState)
    try {
      nativeInitBridge()
    } catch (_: Throwable) {}
    captureShareIntent(intent)
    requestNotificationPermissionIfNeeded()
    acquireMulticastLock()
    startKeepAliveService()
  }

  override fun onNewIntent(intent: Intent) {
    super.onNewIntent(intent)
    setIntent(intent)
    captureShareIntent(intent)
  }

  private fun captureShareIntent(intent: Intent?) {
    if (intent == null) return
    val action = intent.action ?: return
    if (action == Intent.ACTION_SEND) {
      val stream = if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.TIRAMISU) {
        intent.getParcelableExtra(Intent.EXTRA_STREAM, Uri::class.java)
      } else {
        @Suppress("DEPRECATION")
        intent.getParcelableExtra(Intent.EXTRA_STREAM)
      }
      synchronized(pendingSharedLock) {
        if (stream != null) {
          pendingSharedUris.add(stream.toString())
        } else {
          val text = intent.getStringExtra(Intent.EXTRA_TEXT)
          if (!text.isNullOrBlank()) {
            pendingSharedText = text
          }
        }
      }
    } else if (action == Intent.ACTION_SEND_MULTIPLE) {
      val streams = if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.TIRAMISU) {
        intent.getParcelableArrayListExtra(Intent.EXTRA_STREAM, Uri::class.java)
      } else {
        @Suppress("DEPRECATION")
        intent.getParcelableArrayListExtra(Intent.EXTRA_STREAM)
      }
      if (!streams.isNullOrEmpty()) {
        synchronized(pendingSharedLock) {
          for (u in streams) {
            if (u != null) pendingSharedUris.add(u.toString())
          }
        }
      }
    }
  }

  /** Called from Rust via JNI to drain shared content:// URIs from Android Share Sheet. */
  fun takePendingSharedUris(): Array<String> {
    synchronized(pendingSharedLock) {
      if (pendingSharedUris.isEmpty()) return emptyArray()
      val arr = pendingSharedUris.toTypedArray()
      pendingSharedUris.clear()
      return arr
    }
  }

  /** Called from Rust via JNI to drain shared text from Android Share Sheet. */
  fun takePendingSharedText(): String {
    synchronized(pendingSharedLock) {
      val t = pendingSharedText ?: ""
      pendingSharedText = null
      return t
    }
  }

  private fun requestNotificationPermissionIfNeeded() {
    if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.TIRAMISU) {
      val granted = ContextCompat.checkSelfPermission(
        this,
        Manifest.permission.POST_NOTIFICATIONS
      ) == PackageManager.PERMISSION_GRANTED
      if (!granted) {
        ActivityCompat.requestPermissions(
          this,
          arrayOf(Manifest.permission.POST_NOTIFICATIONS),
          1002
        )
      }
    }
  }

  private fun startKeepAliveService() {
    try {
      val intent = Intent(this, TransferService::class.java)
      if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.O) {
        startForegroundService(intent)
      } else {
        startService(intent)
      }
    } catch (_: Exception) {
      // Ignore if OEM blocks foreground service start
    }
  }

  private fun stopKeepAliveService() {
    try {
      stopService(Intent(this, TransferService::class.java))
    } catch (_: Exception) {}
  }

  private fun acquireMulticastLock() {
    try {
      val wifi = applicationContext.getSystemService(Context.WIFI_SERVICE) as? WifiManager
      multicastLock = wifi?.createMulticastLock("codedrop-nearby")?.apply {
        setReferenceCounted(false)
        acquire()
      }
    } catch (_: Exception) {
      // Ignore if device lacks Wi-Fi hardware
    }
  }

  /** Called from Rust via JNI to get a friendly phone model name. */
  fun getDeviceModel(): String {
    return try {
      val model = Build.MODEL?.trim().orEmpty()
      val mfg = Build.MANUFACTURER?.trim().orEmpty()
      when {
        model.isEmpty() -> "Android Phone"
        mfg.isEmpty() || model.startsWith(mfg, ignoreCase = true) -> model
        else -> "$mfg $model"
      }
    } catch (_: Exception) {
      "Android Phone"
    }
  }

  /** Called from Rust via JNI to resolve the real file name of a content:// URI. */
  fun getContentDisplayName(uriStr: String): String {
    return try {
      val uri = Uri.parse(uriStr)
      contentResolver.query(uri, arrayOf(OpenableColumns.DISPLAY_NAME), null, null, null)?.use { c ->
        if (c.moveToFirst()) {
          val idx = c.getColumnIndex(OpenableColumns.DISPLAY_NAME)
          if (idx >= 0) return c.getString(idx) ?: ""
        }
      }
      ""
    } catch (_: Exception) {
      ""
    }
  }

  /** Called from Rust via JNI to resolve the byte size of a content:// URI. */
  fun getContentSize(uriStr: String): Long {
    return try {
      val uri = Uri.parse(uriStr)
      contentResolver.query(uri, arrayOf(OpenableColumns.SIZE), null, null, null)?.use { c ->
        if (c.moveToFirst()) {
          val idx = c.getColumnIndex(OpenableColumns.SIZE)
          if (idx >= 0 && !c.isNull(idx)) return c.getLong(idx)
        }
      }
      contentResolver.openAssetFileDescriptor(uri, "r")?.use { afd ->
        if (afd.length >= 0) return afd.length
      }
      -1L
    } catch (_: Exception) {
      -1L
    }
  }

  /**
   * Called from Rust via JNI after a file finishes downloading into app-private storage.
   * Exports the file into public Downloads/CodeDrop/<relPath> via MediaStore (API 29+)
   * so it appears immediately in the phone's Downloads/Files app without needing
   * MANAGE_EXTERNAL_STORAGE, then deletes the private copy.
   * Returns "" on success, or an error description on failure.
   */
  fun exportToDownloads(srcPath: String, relPath: String): String {
    return try {
      val src = File(srcPath)
      if (!src.exists() || !src.isFile) return "Source file not found"

      val normalized = relPath.replace('\\', '/').trim('/')
      val lastSlash = normalized.lastIndexOf('/')
      val subDir = if (lastSlash > 0) normalized.substring(0, lastSlash) else ""
      val fileName = if (lastSlash >= 0) normalized.substring(lastSlash + 1) else normalized
      val safeName = if (fileName.isBlank()) src.name else fileName

      val ext = safeName.substringAfterLast('.', "").lowercase()
      val mimeType = if (ext.isNotEmpty()) {
        MimeTypeMap.getSingleton().getMimeTypeFromExtension(ext) ?: "application/octet-stream"
      } else {
        "application/octet-stream"
      }

      if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.Q) {
        val relativeDir = if (subDir.isEmpty()) {
          "${Environment.DIRECTORY_DOWNLOADS}/CodeDrop"
        } else {
          "${Environment.DIRECTORY_DOWNLOADS}/CodeDrop/$subDir"
        }
        val values = ContentValues().apply {
          put(MediaStore.MediaColumns.DISPLAY_NAME, safeName)
          put(MediaStore.MediaColumns.MIME_TYPE, mimeType)
          put(MediaStore.MediaColumns.RELATIVE_PATH, relativeDir)
          put(MediaStore.MediaColumns.IS_PENDING, 1)
        }
        val resolver = applicationContext.contentResolver
        val uri = resolver.insert(MediaStore.Downloads.EXTERNAL_CONTENT_URI, values)
          ?: return "MediaStore insert failed"

        try {
          resolver.openOutputStream(uri)?.use { out ->
            FileInputStream(src).use { inp ->
              val buf = ByteArray(1024 * 1024)
              while (true) {
                val n = inp.read(buf)
                if (n <= 0) break
                out.write(buf, 0, n)
              }
              out.flush()
            }
          } ?: return "Could not open MediaStore output stream"

          val done = ContentValues().apply {
            put(MediaStore.MediaColumns.IS_PENDING, 0)
          }
          resolver.update(uri, done, null, null)
          src.delete()
          ""
        } catch (e: Exception) {
          try { resolver.delete(uri, null, null) } catch (_: Exception) {}
          e.message ?: "Export failed"
        }
      } else {
        @Suppress("DEPRECATION")
        val dlRoot = Environment.getExternalStoragePublicDirectory(Environment.DIRECTORY_DOWNLOADS)
        val outDir = if (subDir.isEmpty()) File(dlRoot, "CodeDrop") else File(File(dlRoot, "CodeDrop"), subDir)
        if (!outDir.exists()) outDir.mkdirs()
        var target = File(outDir, safeName)
        var counter = 1
        while (target.exists()) {
          val dot = safeName.lastIndexOf('.')
          val nextName = if (dot > 0) {
            "${safeName.substring(0, dot)} ($counter)${safeName.substring(dot)}"
          } else {
            "$safeName ($counter)"
          }
          target = File(outDir, nextName)
          counter++
        }
        FileInputStream(src).use { inp ->
          FileOutputStream(target).use { out ->
            val buf = ByteArray(1024 * 1024)
            while (true) {
              val n = inp.read(buf)
              if (n <= 0) break
              out.write(buf, 0, n)
            }
            out.flush()
          }
        }
        MediaScannerConnection.scanFile(applicationContext, arrayOf(target.absolutePath), arrayOf(mimeType), null)
        src.delete()
        ""
      }
    } catch (e: Exception) {
      e.message ?: "Export failed"
    }
  }

  override fun onDestroy() {
    try {
      multicastLock?.let { if (it.isHeld) it.release() }
    } catch (_: Exception) {}
    multicastLock = null
    if (isFinishing) {
      stopKeepAliveService()
    }
    super.onDestroy()
  }
}
