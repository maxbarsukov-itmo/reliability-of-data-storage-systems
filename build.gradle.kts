plugins {
    kotlin("jvm") version "2.2.21"
    application
}

repositories { mavenCentral() }

kotlin { jvmToolchain(21) }

dependencies {
    implementation("com.google.code.gson:gson:2.13.2")
    runtimeOnly("org.webjars:swagger-ui:5.29.5")
    testImplementation("junit:junit:4.13.2")
}

application { mainClass.set("raftkv.MainKt") }

distributions.main {
    contents { from("LICENSE") }
}

tasks.test {
    systemProperty("node.classpath", sourceSets.main.get().runtimeClasspath.asPath)
    testLogging { events("passed", "failed") }
}

tasks.register<JavaExec>("experiment") {
    group = "verification"
    javaLauncher.set(javaToolchains.launcherFor { languageVersion.set(JavaLanguageVersion.of(21)) })
    description = "Run failure scenarios on separate JVMs and record observations"
    classpath = sourceSets.test.get().runtimeClasspath
    mainClass.set("raftkv.ExperimentKt")
}

tasks.register<JavaExec>("probe") {
    group = "verification"
    javaLauncher.set(javaToolchains.launcherFor { languageVersion.set(JavaLanguageVersion.of(21)) })
    classpath = sourceSets.test.get().runtimeClasspath
    mainClass.set("raftkv.ProbeKt")
}
