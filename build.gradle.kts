plugins {
    id("com.android.library") version "8.9.2"
    id("org.jetbrains.kotlin.android") version "2.1.20"
    id("org.jetbrains.kotlin.jvm") version "2.1.20" apply false
    id("org.jetbrains.kotlin.plugin.serialization") version "2.1.20"
    id("org.jetbrains.kotlin.plugin.compose") version "2.1.20" apply false
    id("com.android.application") version "8.9.2" apply false
    id("org.jetbrains.kotlinx.kover") version "0.9.1" apply false
    `maven-publish`
    signing
}
group = providers.gradleProperty("publishingGroup").orElse("com.github.henriquealbert").get()
version = "0.1.5"
android {
    namespace = "io.github.henriquealbert.transmit"
    compileSdk = 35
    defaultConfig { minSdk = 24 }
    compileOptions { sourceCompatibility = JavaVersion.VERSION_17; targetCompatibility = JavaVersion.VERSION_17 }
    publishing {
        singleVariant("release") {
            withSourcesJar()
            withJavadocJar()
        }
    }
}
kotlin { jvmToolchain(17) }
dependencies {
    api("org.jetbrains.kotlinx:kotlinx-coroutines-core:1.10.1")
    api("org.jetbrains.kotlinx:kotlinx-serialization-json:1.8.0")
    api("com.squareup.okhttp3:okhttp:4.12.0")
    implementation("com.squareup.okhttp3:okhttp-sse:4.12.0")
}
fun secretOrProperty(propertyName: String, envName: String): String? =
    providers.gradleProperty(propertyName).orNull ?: providers.environmentVariable(envName).orNull

afterEvaluate {
    val centralUsername = secretOrProperty("mavenCentralUsername", "MAVEN_CENTRAL_USERNAME")
    val centralPassword = secretOrProperty("mavenCentralPassword", "MAVEN_CENTRAL_PASSWORD")
    val signingKey = secretOrProperty("signingKey", "SIGNING_KEY")
    val signingPassword = secretOrProperty("signingPassword", "SIGNING_PASSWORD")

    publishing {
        publications.create<MavenPublication>("release") {
            from(components["release"])
            artifactId = "transmit-kotlin"
            pom {
                name.set("transmit-kotlin")
                description.set("Kotlin and Android client for AdonisJS Transmit")
                url.set("https://github.com/henriquealbert/transmit-kotlin")
                licenses { license { name.set("MIT"); url.set("https://opensource.org/license/mit") } }
                developers {
                    developer {
                        id.set("henriquealbert")
                        name.set("Henrique Albert Schmaiske")
                        email.set("henrique@elcubo.io")
                    }
                }
                scm {
                    url.set("https://github.com/henriquealbert/transmit-kotlin")
                    connection.set("scm:git:git://github.com/henriquealbert/transmit-kotlin.git")
                    developerConnection.set("scm:git:ssh://github.com/henriquealbert/transmit-kotlin.git")
                }
            }
        }
        if (!centralUsername.isNullOrBlank() && !centralPassword.isNullOrBlank()) {
            repositories {
                maven {
                    name = "central"
                    url = uri("https://ossrh-staging-api.central.sonatype.com/service/local/staging/deploy/maven2/")
                    credentials {
                        username = centralUsername
                        password = centralPassword
                    }
                }
            }
        }
    }

    if (!signingKey.isNullOrBlank()) {
        signing {
            useInMemoryPgpKeys(signingKey, signingPassword.orEmpty())
            sign(publishing.publications["release"])
        }
    }
}
