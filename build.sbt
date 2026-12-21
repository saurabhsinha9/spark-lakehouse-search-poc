ThisBuild / scalaVersion := "2.12.18"
ThisBuild / version := "0.1.0"
ThisBuild / organization := "example"

lazy val root = (project in file("."))
  .settings(
    name := "spark-lakehouse-search-poc",
    libraryDependencies ++= Seq(
      "org.apache.spark" %% "spark-sql" % "3.5.7" % Provided,
      "org.apache.iceberg" %
        "iceberg-spark-runtime-3.5_2.12" %
        "1.12.0"
    ),
    Compile / mainClass := Some("poc.LakehousePoc")
  )
