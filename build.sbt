val pekkoVersion     = "1.7.1"
val pekkoHttpVersion = "1.4.1"

lazy val root = project
  .in(file("."))
  .settings(
    name         := "monitoring-modele",
    version      := "0.1.0-SNAPSHOT",
    scalaVersion := "3.9.0",
    scalacOptions ++= Seq("-deprecation", "-feature", "-Wunused:all"),
    libraryDependencies ++= Seq(
      "org.apache.pekko" %% "pekko-actor-typed" % pekkoVersion,
      "org.apache.pekko" %% "pekko-stream"      % pekkoVersion,
      "org.apache.pekko" %% "pekko-stream-typed" % pekkoVersion,
      "org.apache.pekko" %% "pekko-http"        % pekkoHttpVersion,
      "org.apache.pekko" %% "pekko-slf4j"       % pekkoVersion,
      "ch.qos.logback"    % "logback-classic"   % "1.5.38",
      "org.scalameta"    %% "munit"             % "1.3.6" % Test
    ),
    run / fork := true
  )
