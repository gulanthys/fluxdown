package com.fluxdown.bridge

import android.content.Context
import android.os.ParcelFileDescriptor
import android.system.ErrnoException
import android.system.Os
import android.system.OsConstants
import android.system.StructStat
import android.util.Log
import com.fluxdown.core.host.HostSession as HostPort
import com.fluxdown.core.update.AppUpdateConfig
import com.fluxdown.core.update.AppUpdatePort
import java.io.Closeable
import java.io.File
import java.io.FileDescriptor
import java.io.IOException
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.withContext

/**
 * 进程内唯一的 Rust 入口：持有唯一一个 [FluxCore]（一个 tokio 运行时 + 至多一个本机 daemon/agent）。
 *
 * 生成的 UniFFI 类型（[FluxCore]、`HostSession`、`*Dto`）不外泄：对外只暴露 `:core` 的 [HostPort] 端口，
 * 所有 [FluxException] 在这里归一为 `HostException`。
 */
object FluxBridge {
    // 首次访问才加载 libfluxdown_mobile.so（JNA）并建 tokio 运行时：下面的入口都切到 IO，避免卡主线程。
    private val coreState = lazy(LazyThreadSafetyMode.SYNCHRONIZED) { FluxCore() }
    private val core by coreState

    /** Read the active native sink without starting the core or waiting for the host. */
    fun androidLogDirectory(engine: Boolean): String? =
        if (coreState.isInitialized()) core.androidLogDirectory(engine) else null

    /**
     * 启动进程内 daemon + 内嵌 agent。只有默认下载目录 [saveDir] 可由调用方指定；
     * 引擎和日志目录取自应用沙盒，直到 Rust 接管后才释放目录描述符。
     */
    suspend fun openLocal(context: Context, saveDir: String, deviceName: String?): HostPort =
        withContext(Dispatchers.IO) {
            val app = context.applicationContext
            pinDirectory(app.filesDir, "fluxdown").use { data ->
                pinExternalLogs(app).use { logs ->
                    openLocal(
                        LocalHostConfig(
                            dataDir = data.path,
                            dataDevice = data.stat.st_dev.toULong(),
                            dataObject = data.stat.st_ino.toULong(),
                            externalLogDir = logs?.path,
                            externalLogDevice = logs?.stat?.st_dev?.toULong(),
                            externalLogObject = logs?.stat?.st_ino?.toULong(),
                            saveDir = saveDir,
                            platform = "android",
                            deviceName = deviceName,
                        ),
                    )
                }
            }
        }

    internal suspend fun openLocal(config: LocalHostConfig): HostPort =
        guarded { RustHostSession(core.openLocal(config)) }

    enum class DiagnosticSource(val child: String) { HOST("android"), AGENT("agent"), ENGINE("engine") }

    /** The descriptor path is valid only for the synchronous operation; return the stable path for display. */
    fun withDiagnostics(
        context: Context, source: DiagnosticSource, external: Boolean, operation: (File) -> Unit,
    ): File {
        val app = context.applicationContext
        try {
            val pinned = when {
                external -> pinDirectory(
                    app.getExternalFilesDir(null) ?: throw IOException("External storage unavailable"),
                    "logs", "diagnostics", source.child,
                )
                source == DiagnosticSource.HOST -> pinDirectory(app.noBackupFilesDir, "diagnostics", "redacted")
                else -> pinDirectory(app.filesDir, "fluxdown", "diagnostic-logs", source.child)
            }
            return pinned.use { directory ->
                ParcelFileDescriptor.dup(directory.fd).use { descriptor ->
                    operation(File("/proc/self/fd/${descriptor.fd}"))
                }
                File(directory.path)
            }
        } catch (error: ErrnoException) {
            throw IOException("Diagnostics directory unavailable", error)
        } catch (error: SecurityException) {
            throw IOException("Diagnostics access denied", error)
        }
    }

    /** 连接远端 `fluxdown-agent --server`（完成连接 + 鉴权 + 握手 + 首个快照才返回）；[endpoint] 接受 `http(s)://` / `ws(s)://`。 */
    suspend fun openRemote(endpoint: String, accessKey: String): HostPort = withContext(Dispatchers.IO) {
        guarded { RustHostSession(core.openRemote(endpoint, accessKey)) }
    }

    /** 应用自更新器（进程内唯一，首次 [config] 生效）；与本机 / 远端主机无关。 */
    suspend fun appUpdater(config: AppUpdateConfig): AppUpdatePort = withContext(Dispatchers.IO) {
        guarded { RustAppUpdater(core.appUpdater(config.toDto())) }
    }

    /** 停止进程内本机引擎（进程即将退出 / 用户关闭本机引擎时）。 */
    suspend fun shutdownLocal() = withContext(Dispatchers.IO) { guarded { core.shutdownLocal() } }
}

private class PinnedDirectory(val path: String, val stat: StructStat, val fd: FileDescriptor) : Closeable {
    override fun close() = Os.close(fd)
}

private fun pinExternalLogs(app: Context): PinnedDirectory? = try {
    app.getExternalFilesDir(null)?.let { pinDirectory(it, "logs", "diagnostics") }
} catch (error: CancellationException) {
    throw error
} catch (error: Exception) {
    Log.w("FluxDown", "External diagnostics unavailable: ${error.javaClass.simpleName}")
    null
}

private fun pinDirectory(root: File, vararg children: String): PinnedDirectory {
    // Android 的 Os 没有 openat/mkdirat。通过仍持有的父目录描述符逐级解析固定的单个名称，
    // 避免检查 logs 后再按绝对路径创建 diagnostics 时跟随被替换的父目录。
    val flags = OsConstants.O_RDONLY or OsConstants.O_NOFOLLOW or OsConstants.O_NONBLOCK
    var fd = Os.open(root.path, flags, 0)
    var file = root
    try {
        for (name in children) {
            ParcelFileDescriptor.dup(fd).use { parent ->
                val child = "/proc/self/fd/${parent.fd}/$name"
                val previous = fd
                fd = try {
                    Os.open(child, flags, 0)
                } catch (error: ErrnoException) {
                    if (error.errno != OsConstants.ENOENT) throw error
                    try {
                        Os.mkdir(child, OsConstants.S_IRWXU)
                    } catch (race: ErrnoException) {
                        if (race.errno != OsConstants.EEXIST) throw race
                    }
                    Os.open(child, flags, 0)
                }
                Os.close(previous)
            }
            file = File(file, name)
        }
        val stat = Os.fstat(fd)
        if (!OsConstants.S_ISDIR(stat.st_mode)) throw IOException("Expected a host directory")
        return PinnedDirectory(file.path, stat, fd)
    } catch (error: Throwable) {
        Os.close(fd)
        throw error
    }
}
