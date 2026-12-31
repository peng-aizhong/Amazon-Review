package com.amazonreviews.streaming

import java.io.File
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Paths, StandardOpenOption}

/**
 * 实时流一键联动管理器：
 *  - 启动实时流时自动确保 Zookeeper(2181) 与 Kafka(9092) 运行，并创建 topic amazon-reviews-replay；
 *  - 每次启动实时流前重置 flink_alerts.jsonl 与 flink_alert_stats.json，使累计指标从 0 开始；
 *  - 以独立 JVM（带 Java 21 所需 --add-opens）自动拉起 FlinkAlertJob 消费 Kafka，
 *    使页面全部累计图表与实时流同步更新；
 *  - 停止实时流时结束由本管理器拉起的 Flink 进程；后端退出时清理本管理器拉起的全部子进程。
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
  @volatile private var zkProc: Option[Process] = None
  @volatile private var kafkaProc: Option[Process] = None

  private val KafkaLibs = "D:/kafka/libs/*"
  private val KafkaZkProps = "D:/AmazonReviews/data/kafka-zk.properties"
  private val KafkaServerProps = "D:/AmazonReviews/data/kafka-server.properties"
  private val KafkaTopic = "amazon-reviews-replay"

  private def javaBin: String = {
    val home = System.getProperty("java.home")
    val exe = if (System.getProperty("os.name", "").toLowerCase.contains("win")) "java.exe" else "java"
    new File(home, s"bin/$exe").getAbsolutePath
  }

  private def portOpen(port: Int): Boolean = try {
    val s = new java.net.Socket("127.0.0.1", port)
    s.close()
    true
  } catch { case _: Exception => false }

  private def waitPort(port: Int, timeoutMs: Long): Boolean = {
    val deadline = System.currentTimeMillis() + timeoutMs
    while (System.currentTimeMillis() < deadline) {
      if (portOpen(port)) return true
      Thread.sleep(300)
    }
    portOpen(port)
  }

  private def logDir: File = {
    val dir = new File("D:\\AmazonReviews\\logs")
    if (!dir.exists()) dir.mkdirs()
    dir
  }

  private def spawn(cmd: Seq[String], logName: String): Process = {
    val pb = new ProcessBuilder(cmd: _*)
    val log = new File(logDir, logName)
    pb.redirectOutput(ProcessBuilder.Redirect.appendTo(log))
    pb.redirectError(ProcessBuilder.Redirect.appendTo(log))
    pb.start()
  }

  /** 确保 Zookeeper(2181) 与 Kafka(9092) 就绪，并创建 topic；已运行则直接复用。 */
  def ensureKafka(): String = synchronized {
    val zkUp = portOpen(2181)
    if (!zkUp) {
      zkProc = Some(spawn(Seq(
        javaBin,
        "-Dzookeeper.log.dir=D:/AmazonReviews/logs",
        "-cp", KafkaLibs,
        "org.apache.zookeeper.server.quorum.QuorumPeerMain",
        KafkaZkProps), "zookeeper_autostart.log"))
      // Zookeeper 首次启动可能清理旧快照，约需 30~60 秒，放宽到 75 秒
      if (!waitPort(2181, 75000))
        throw new IllegalStateException("Zookeeper 启动超时（2181 端口 75 秒内未就绪），请稍后重试启动实时流")
    }
    val kafkaUp = portOpen(9092)
    if (!kafkaUp) {
      kafkaProc = Some(spawn(Seq(
        javaBin, "-Xmx512m",
        "-Dkafka.logs.dir=D:/AmazonReviews/logs",
        "-cp", KafkaLibs,
        "kafka.Kafka",
        KafkaServerProps), "kafka_autostart.log"))
      if (!waitPort(9092, 60000)) {
        // 首次启动失败一次时清理残留进程，给出可读提示，避免页面只显示 500
        kafkaProc.foreach { p => if (p.isAlive) p.destroy() }
        throw new IllegalStateException("Kafka 启动超时（9092 端口 60 秒内未就绪），请稍后重试启动实时流")
      }
      // 创建 topic（3 分区，已存在则跳过）
      try {
        val t = spawn(Seq(
          javaBin, "-cp", KafkaLibs,
          "org.apache.kafka.tools.TopicCommand",
          "--create", "--if-not-exists",
          "--topic", KafkaTopic,
          "--partitions", "3", "--replication-factor", "1",
          "--bootstrap-server", "localhost:9092"), "kafka_topic_init.log")
        t.waitFor(15, java.util.concurrent.TimeUnit.SECONDS)
      } catch { case _: Throwable => /* topic 由生产者自动创建 */ }
    }
    s"Kafka 就绪（localhost:9092，topic=$KafkaTopic；Zookeeper=${if (zkUp) "已运行" else "自动启动"}，Kafka=${if (kafkaUp) "已运行" else "自动启动"}）"
  }

  // 后端退出时清理本管理器启动的子进程（Flink 与自动拉起的 Kafka/Zookeeper）
  Runtime.getRuntime.addShutdownHook(new Thread(() => {
    stopFlink()
    kafkaProc.foreach(p => if (p.isAlive) p.destroy())
    zkProc.foreach(p => if (p.isAlive) p.destroy())
  }))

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

  private def logFile: File = new File(logDir, "flink_alert_autostart.log")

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

  /** 停止由本管理器拉起的 Flink 进程，并清理上次后端被强杀时遗留的 Flink 进程，避免多个消费者争抢 Kafka 分区。 */
  def stopFlink(): Unit = synchronized {
    proc.foreach { p => if (p.isAlive) p.destroy() }
    proc = None
    val stale = scala.collection.mutable.ArrayBuffer.empty[ProcessHandle]
    try {
      val it = ProcessHandle.allProcesses().iterator()
      val self = ProcessHandle.current().pid()
      while (it.hasNext) {
        val ph = it.next()
        if (ph.pid() != self && ph.isAlive) {
          val cmd = ph.info().commandLine()
          if (cmd.isPresent && cmd.get().contains("FlinkAlertJob")) {
            stale += ph
            ph.destroy()
          }
        }
      }
    } catch { case _: Throwable => }
    if (stale.nonEmpty) {
      try Thread.sleep(1000) catch { case _: InterruptedException => Thread.currentThread().interrupt() }
      stale.foreach { ph => if (ph.isAlive) ph.destroyForcibly() }
    }
  }
}
