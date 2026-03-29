lazy val root = (project in file("."))
  .settings(
    name := "sla-triage-agent",
    version := "0.1.0",
    scalaVersion := "3.7.1",

    libraryDependencies ++= Seq(
      "org.llm4s"          %% "llm4s-core"    % "0.3.1+9291b6b672-SNAPSHOT",
      "org.apache.kafka"    % "kafka-clients"  % "3.9.0",
      "com.lihaoyi"        %% "upickle"        % "4.1.0",
      "com.typesafe"        % "config"         % "1.4.3",
      "org.slf4j"           % "slf4j-simple"   % "2.0.16",
    ),

    // Assembly config
    assembly / mainClass := Some("st.btu.agentic.ai.playground.sla.agent.AgentService"),
    assembly / assemblyMergeStrategy := {
      case PathList("META-INF", "services", _*) => MergeStrategy.concat
      case PathList("META-INF", _*)             => MergeStrategy.discard
      case "module-info.class"                  => MergeStrategy.discard
      case x                                    => MergeStrategy.first
    },
  )
