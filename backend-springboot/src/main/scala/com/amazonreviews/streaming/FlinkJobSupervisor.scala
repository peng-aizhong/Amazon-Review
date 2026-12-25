package com.amazonreviews.streaming

import java.io.File
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Paths, StandardOpenOption}

/**
 * 实时流一键联动管理器：
 *  - 每次启动实时流前重置 flink_alerts.jsonl 与 flink_alert_stats.json，使累计指标从 0 开始；
 *  - 以独立 JVM（带 Java 21 所需 --add-opens）自动拉起 FlinkAlertJob 消费 Kafka，
 *    使页面全部累计图表与实时流同步更新；
 *  - 停止实时流时结束由本管理器拉起的 Flink 进程。
 */
object FlinkJobSupervisor {

  private val AddOpens = Seq(
    "--add-opens=java.base/java.lang=ALL-UNNAMED",
    "--add-opens=java.base/java.lang.invoke=ALL-UNNAMED",
    "--add-opens=java.base/java.lang.reflect=ALL-UNNAMED",
    "--add-opens=java.base/java.io=ALL-UNNAMED",
    "--add-opens=java.base/java.net=ALL-UNNAMED",
    "--add-opens=java.base/java.nio=ALL-UNNAMED",
    "--add-opens=java.base/java.util=ALL-UNNAMED",
    "--add-opens=java.base/java.util.concurrent=ALL-UNNAMED",
    "--add-opens=java.base/java.util.concurrent.atomic=ALL-UNNAMED",
    "--add-opens=java.base/jdk.internal.ref=ALL-UNNAMED",
    "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED",
    "--add-opens=java.base/sun.nio.cs=ALL-UNNAMED",
    "--add-opens=java.base/sun.security.action=ALL-UNNAMED",
    "--add-opens=java.base/sun.util.calendar=ALL-UNNAMED",
    "--add-opens=java.security.jgss/sun.security.krb5=ALL-UNNAMED"
  )

  @volatile private var proc: Option[Process] = None

  private def resolvePath(propsKey: String, envKey: String, fileName: String): String = {
    val explicit = sys.props.get(propsKey)
      .orElse(sys.env.get(envKey))
      .orElse(sys.env.get("AMAZON_OUTPUT_DIR").map(d => s"$d/$fileName"))
    explicit.filter(p => Option(new java.io.File(p).getParentFile).exists(_.isDirectory))
      .getOrElse {
        val defaults = Seq(
          s"D:\\AmazonReviews\\data\\model_output\\$fileName",
          s"D:\\AmazonReviews\\data\\analysis\\output\\$fileName")
        defaults.find(p => new java.io.File(p).exists)
          .getOrElse(explicit.getOrElse(defaults.head))
      }
  }

  def alertsPath: String = resolvePath("flink.alerts.path", "FLINK_ALERTS_PATH", "flink_alerts.jsonl")
  def statsPath: String = resolvePath("flink.alert.stats.path", "FLINK_ALERT_STATS_PATH", "flink_alert_stats.json")

  private def logFile: File = {
    val dir = new File("D:\\AmazonReviews\\logs")
    if (!dir.exists()) dir.mkdirs()
    new File(dir, "flink_alert_autostart.log")
  }

  private def writeEmpty(path: String, content: String): Unit = {
    val p = Paths.get(path)
    Option(p.getParent).foreach(Files.createDirectories(_))
    Files.write(p, content.getBytes(StandardCharsets.UTF_8),
      StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING)
  }

  /** 每次启动实时流时清空累计告警与运行指标，保证从 0 重新统计。 */
  def resetData(): Unit = {
    writeEmpty(alertsPath, "")
    writeEmpty(statsPath,
      """{"events_processed":0,"windows_triggered":0,"alerts_raw":0,"alerts_emitted":0,"alerts_deduplicated":0,"elapsed_ms":0,"throughput_events_per_sec":0.0,"avg_window_lag_ms":0.0}""")
  }

  /** 如果已有本管理器拉起的 Flink 进程则先结束，再启动新进程。 */
  def startFlink(): String = synchronized {
    stopFlink()
    val javaBin = {
      val home = System.getProperty("java.home")
      val exe = if (System.getProperty("os.name", "").toLowerCase.contains("win")) "java.exe" else "java"
      new File(home, s"bin/$exe").getAbsolutePath
    }
    val cp = System.getProperty("java.class.path")
    val cmd = Seq(javaBin) ++ AddOpens ++ Seq(
      "-Dfile.encoding=UTF-8",
      s"-Dflink.alerts.path=$alertsPath",
      s"-Dflink.alert.stats.path=$statsPath",
      "-cp", cp,
      "com.amazonreviews.streaming.FlinkAlertJob")
    val pb = new ProcessBuilder(cmd: _*)
    val log = logFile
    pb.redirectOutput(ProcessBuilder.Redirect.appendTo(log))
    pb.redirectError(ProcessBuilder.Redirect.appendTo(log))
    val p = pb.start()
    proc = Some(p)
    // 等待 Flink 本地集群初始化，避免漏掉生产者启动后的首批事件
    Thread.sleep(2500)
    s"FlinkAlertJob 已自动启动（pid=${p.pid()}，日志 ${log.getAbsolutePath}）"
  }

  /** 停止由本管理器拉起的 Flink 进程。 */
  def stopFlink(): Unit = synchronized {
    proc.foreach { p => if (p.isAlive) p.destroy() }
    proc = None
  }
}
