rootProject.name = "hello-rabbitmq"

dependencyResolutionManagement {
    repositories {
        maven {
            url = uri("https://nexus.auto-hmg.io/repository/maven-public/")
        }
    }
}

pluginManagement {
    repositories {
        maven {
            url = uri("https://nexus.auto-hmg.io/repository/maven-gradle-plugin/")
        }
    }
}