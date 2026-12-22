plugins {
    id("org.jetbrains.kotlin.jvm")
    id("org.jetbrains.kotlin.plugin.serialization")
    id("org.jetbrains.kotlinx.kover")
}
kotlin {
    jvmToolchain(17)
    sourceSets.main { kotlin.srcDir("../src/main/kotlin") }
}
val okhttpVersion = providers.gradleProperty("okhttpVersion").orElse("4.12.0").get()
dependencies {
    implementation("org.jetbrains.kotlinx:kotlinx-coroutines-core:1.10.1")
    implementation("org.jetbrains.kotlinx:kotlinx-serialization-json:1.8.0")
    implementation(platform("com.squareup.okhttp3:okhttp-bom:$okhttpVersion"))
    implementation("com.squareup.okhttp3:okhttp")
    implementation("com.squareup.okhttp3:okhttp-sse")
    testImplementation(kotlin("test-junit"))
    testImplementation("org.jetbrains.kotlinx:kotlinx-coroutines-test:1.10.1")
    testImplementation("com.squareup.okhttp3:mockwebserver")
}
tasks.test {
    useJUnit()
    exclude("**/IntegrationTest*")
}
val integrationTest by tasks.registering(Test::class) {
    description = "Runs against the local AdonisJS integration and chat servers (npm ci required)."
    group = "verification"
    testClassesDirs = sourceSets.test.get().output.classesDirs
    classpath = sourceSets.test.get().runtimeClasspath
    include("**/IntegrationTest*")
    useJUnit()
    testLogging { exceptionFormat = org.gradle.api.tasks.testing.logging.TestExceptionFormat.FULL }
    inputs.files(rootProject.file("integration-server/server.mjs"), rootProject.file("Examples/Backend/server.mjs"))
    inputs.files(
        rootProject.file("integration-server/node_modules/@adonisjs/core/package.json"),
        rootProject.file("integration-server/node_modules/@adonisjs/transmit/package.json"),
    )
    systemProperty("transmit.server", rootProject.file("integration-server/server.mjs").absolutePath)
    systemProperty("transmit.example.server", rootProject.file("Examples/Backend/server.mjs").absolutePath)
    shouldRunAfter(tasks.test)
}
kover.reports.verify.rule { minBound(100) }
tasks.check { dependsOn("koverVerify", integrationTest) }
