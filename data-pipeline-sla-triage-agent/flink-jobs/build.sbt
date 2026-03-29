val flinkVersion = "2.2.0"
val flinkScalaApiVersion = "2.2.1"
val flinkKafkaVersion = "4.0.1-2.0"

lazy val root = (project in file("."))
  .settings(
    name := "sla-triage-flink-jobs",
    version := "0.1.0",
    scalaVersion := "3.7.1",
    scalacOptions += "-Xmax-inlines:128",

    libraryDependencies ++= Seq(
      "org.flinkextended" %% "flink-scala-api-2" % flinkScalaApiVersion,
      "org.apache.flink"   % "flink-streaming-java" % flinkVersion % Provided,
      "org.apache.flink"   % "flink-clients"         % flinkVersion % Provided,
      "org.apache.flink"   % "flink-connector-kafka" % flinkKafkaVersion,
      "com.lihaoyi"       %% "upickle"               % "4.1.0",
    ),

    // Run locally with Flink mini-cluster
    Compile / run / fork := true,
    Compile / run / javaOptions ++= Seq(
      "--add-opens=java.base/java.util=ALL-UNNAMED",
      "--add-opens=java.base/java.lang=ALL-UNNAMED",
    ),

    // Assembly config
    assembly / mainClass := Some("st.btu.agentic.ai.playground.sla.contextbuilder.ContextBuilderJob"),
    assembly / assemblyMergeStrategy := {
      case PathList("META-INF", "services", _*) => MergeStrategy.concat
      case PathList("META-INF", _*)             => MergeStrategy.discard
      case "module-info.class"                  => MergeStrategy.discard
      case x                                    => MergeStrategy.first
    },
  )
